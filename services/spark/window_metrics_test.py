import os
import math

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from schemas import TRAFFIC_SCHEMA
from metrics import calculate_snapshot_metrics
from window_metrics import calculate_window_metrics


KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka:29092",
)


def main():

    spark = (
        SparkSession.builder
        .appName("TrafficWindowMetricsTest")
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
            .dropDuplicates()
            .cache()
        )

        snapshot_df = (
            calculate_snapshot_metrics(traffic_df)
            .cache()
        )

        window_df = (
            calculate_window_metrics(snapshot_df)
            .cache()
        )

        snapshot_count = snapshot_df.count()

        total_windows = window_df.count()

        complete_windows = (
            window_df
            .filter(F.col("window_complete"))
            .count()
        )

        incomplete_windows = (
            total_windows - complete_windows
        )

        print("\n========== WINDOW SUMMARY ==========")

        print(f"Total snapshots: {snapshot_count}")
        print(f"Total windows: {total_windows}")
        print(f"Complete windows: {complete_windows}")
        print(f"Incomplete windows: {incomplete_windows}")

        summary_df = (
            window_df
            .groupBy("scenario_id", "junction_id")
            .agg(
                F.count("*").alias("window_count"),

                F.max("max_vehicle_count").alias(
                    "max_vehicles"
                ),

                F.max("max_halting_count").alias(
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
        )

        print("\n========== SCENARIO SUMMARY ==========")

        summary_df.show(30, truncate=False)

        print("\n========== SAMPLE WINDOWS ==========")

        (
            window_df
            .select(
                "scenario_id",
                "junction_id",
                "window_id",
                "window_start_s",
                "window_end_s",
                "snapshot_count",
                "avg_vehicle_count",
                "max_queue_extent_m",
                "window_complete",
            )
            .orderBy(
                "scenario_id",
                "junction_id",
                "window_id",
            )
            .show(10, truncate=False)
        )

        # Validate total counts

        assert snapshot_count == 6480, (
            f"Unexpected snapshot count: {snapshot_count}"
        )

        assert total_windows == 1080, (
            f"Unexpected window count: {total_windows}"
        )

        assert incomplete_windows == 0, (
            f"Incomplete windows: {incomplete_windows}"
        )

        invalid_windows = (
            window_df
            .filter(
                (F.col("snapshot_count") != 6)
                | (F.col("unique_snapshot_count") != 6)
                | (F.col("complete_snapshot_count") != 6)
            )
            .count()
        )

        assert invalid_windows == 0, (
            f"Invalid windows: {invalid_windows}"
        )

        # Validate scenario and junction results

        results = {
            (row["scenario_id"], row["junction_id"]): row
            for row in summary_df.collect()
        }

        expected_groups = {
            (scenario, junction)
            for scenario in ["S1", "S2", "S3"]
            for junction in ["K1", "K2", "K3"]
        }

        assert set(results) == expected_groups, (
            "Unexpected scenario/junction groups"
        )

        for key, row in results.items():

            assert row["window_count"] == 120, (
                f"Unexpected window count for {key}"
            )

        assert math.isclose(
            results[("S2", "K1")]["max_queue_m"],
            114.26,
            abs_tol=0.01,
        ), "S2-K1 queue mismatch"

        assert math.isclose(
            results[("S3", "K2")]["max_queue_m"],
            45.47,
            abs_tol=0.01,
        ), "S3-K2 queue mismatch"

        print("\nALL WINDOW METRICS TESTS PASSED")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()