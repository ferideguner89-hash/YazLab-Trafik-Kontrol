import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka:29092",
)

REFERENCE_RUN_IDS = [
    "5a191c4d-3e6f-4171-9768-c375f174621a",
    "8c2003da-dd8b-4e95-a7e0-25adfddc25e2",
    "c6c4859c-ae56-4708-8d61-de46dc49a91a",
]

METRIC_COLUMNS = [
    "avg_queue_extent_m",
    "max_queue_extent_m",
    "avg_waiting_time_s",
    "avg_total_waiting_time_s",
    "avg_speed_mps",
    "avg_occupancy_pct",
    "avg_halting_count",
    "approach_avg_queue_m",
    "approach_max_queue_m",
    "approach_avg_occupancy_pct",
    "approach_avg_halting_count",
]


def main():
    spark = (
        SparkSession.builder
        .appName("TrafficDensityAnalysis")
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
                BOOTSTRAP_SERVERS,
            )
            .option("subscribe", "traffic.metrics")
            .option("startingOffsets", "earliest")
            .option("endingOffsets", "latest")
            .load()
        )

        messages = raw_df.select(
            F.col("value").cast("string").alias("value")
        )

        metrics_df = (
            spark.read.json(
                messages.rdd.map(lambda row: row.value)
            )
            .filter(F.col("schema_version") == 2)
            .filter(
                F.col("run_id").isin(REFERENCE_RUN_IDS)
            )
            .filter(F.col("window_complete") == True)
            .dropDuplicates(["metric_id"])
            .cache()
        )

        total_count = metrics_df.count()

        print("\n========== DENSITY ANALYSIS ==========")
        print(f"Reference windows: {total_count}")

        assert total_count == 1080

        print("\n========== WINDOW COUNTS ==========")

        (
            metrics_df
            .groupBy("scenario_id", "junction_id")
            .count()
            .orderBy("scenario_id", "junction_id")
            .show(20, truncate=False)
        )

        for metric in METRIC_COLUMNS:

            print(f"\n========== {metric} ==========")

            (
                metrics_df
                .groupBy("scenario_id", "junction_id")
                .agg(
                    F.count(metric).alias("valid"),
                    F.round(F.min(metric), 3).alias("min"),
                    F.round(F.avg(metric), 3).alias("mean"),
                    F.round(
                        F.percentile_approx(metric, 0.50), 3
                    ).alias("p50"),
                    F.round(
                        F.percentile_approx(metric, 0.75), 3
                    ).alias("p75"),
                    F.round(
                        F.percentile_approx(metric, 0.90), 3
                    ).alias("p90"),
                    F.round(
                        F.percentile_approx(metric, 0.95), 3
                    ).alias("p95"),
                    F.round(F.max(metric), 3).alias("max"),
                )
                .orderBy("scenario_id", "junction_id")
                .show(20, truncate=False)
            )

        print("\nDENSITY ANALYSIS COMPLETED")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()