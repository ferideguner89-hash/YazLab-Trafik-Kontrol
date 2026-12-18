import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from schemas import TRAFFIC_SCHEMA
from metrics import calculate_snapshot_metrics


KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka:29092",
)


def main():

    spark = (
        SparkSession.builder
        .appName("TrafficMetricsTest")
        .master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        raw_df = (
            spark.read
            .format("kafka")
            .option(
                "kafka.bootstrap.servers",
                KAFKA_BOOTSTRAP_SERVERS,
            )
            .option("subscribe", "traffic.raw")
            .option("startingOffsets", "earliest")
            .option("endingOffsets", "latest")
            .load()
        )

        traffic_df = (
            raw_df
            .select(
                F.from_json(
                    F.col("value").cast("string"),
                    TRAFFIC_SCHEMA,
                ).alias("data")
            )
            .select("data.*")
            .withColumn(
                "event_time",
                F.to_timestamp("event_time"),
            )
            .cache()
        )

        raw_count = traffic_df.count()

        print(f"\nRaw traffic records: {raw_count}")

        # Remove identical replay records for this batch test.

        unique_df = traffic_df.dropDuplicates().cache()

        unique_count = unique_df.count()

        print(f"Unique traffic records: {unique_count}")
        print(f"Duplicate records: {raw_count - unique_count}")

        metrics_df = (
            calculate_snapshot_metrics(unique_df)
            .cache()
        )

        snapshot_count = metrics_df.count()

        complete_count = (
            metrics_df
            .filter(F.col("snapshot_complete"))
            .count()
        )

        incomplete_count = snapshot_count - complete_count

        print("\n========== METRICS SUMMARY ==========")
        print(f"Total snapshots: {snapshot_count}")
        print(f"Complete snapshots: {complete_count}")
        print(f"Incomplete snapshots: {incomplete_count}")

        print("\n========== SCENARIO SUMMARY ==========")

        (
            metrics_df
            .groupBy("scenario_id", "junction_id")
            .agg(
                F.count("*").alias("snapshot_count"),
                F.max("total_vehicle_count").alias(
                    "max_vehicles"
                ),
                F.max("total_halting_count").alias(
                    "max_halting"
                ),
                F.max("max_queue_extent_m").alias(
                    "max_queue_m"
                ),
                F.max("approach_max_queue_m").alias(
                    "approach_max_queue_m"
                ),
                F.round(
                    F.avg("avg_occupancy_pct"), 3
                ).alias("mean_occupancy_pct"),
            )
            .orderBy("scenario_id", "junction_id")
            .show(30, truncate=False)
        )

        print("\n========== SAMPLE METRICS ==========")

        (
            metrics_df
            .filter(F.col("total_vehicle_count") > 0)
            .select(
                "scenario_id",
                "junction_id",
                "simulation_time",
                "total_vehicle_count",
                "total_halting_count",
                "avg_speed_mps",
                "avg_occupancy_pct",
                "max_queue_extent_m",
                "snapshot_complete",
            )
            .orderBy(
                "scenario_id",
                "simulation_time",
                "junction_id",
            )
            .show(10, truncate=False)
        )

        if snapshot_count == 0:
            raise RuntimeError("No snapshots generated")

        if incomplete_count > 0:
            raise RuntimeError("Incomplete snapshots detected")

        print("\nALL SNAPSHOT COMPLETENESS TESTS PASSED")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()