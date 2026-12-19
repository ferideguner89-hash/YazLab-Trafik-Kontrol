import os
import math

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from schemas import TRAFFIC_SCHEMA
from metrics import calculate_snapshot_metrics
from window_metrics import calculate_window_metrics


BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka:29092",
)

REFERENCE_RUN_IDS = [
    "5a191c4d-3e6f-4171-9768-c375f174621a",
    "8c2003da-dd8b-4e95-a7e0-25adfddc25e2",
    "c6c4859c-ae56-4708-8d61-de46dc49a91a",
]


def read_topic(spark, topic):
    return (
        spark.read
        .format("kafka")
        .option(
            "kafka.bootstrap.servers",
            BOOTSTRAP_SERVERS,
        )
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .load()
    )


def main():
    spark = (
        SparkSession.builder
        .appName("TrafficStreamingTest")
        .master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:
        raw_metrics = read_topic(
            spark,
            "traffic.metrics",
        )

        messages = raw_metrics.select(
            F.col("value").cast("string").alias("value")
        )

        metrics_df = (
            spark.read.json(
                messages.rdd.map(lambda row: row.value)
            )
            .filter(
                F.col("run_id").isin(REFERENCE_RUN_IDS)
            )
            .filter(
                F.col("schema_version") == 2
            )
            .cache()
        )

        total_count = metrics_df.count()

        unique_count = (
            metrics_df
            .select("metric_id")
            .distinct()
            .count()
        )

        invalid_count = (
            metrics_df
            .filter(
                ~F.coalesce(
                    F.col("window_complete")
                    & (F.col("snapshot_count") == 6)
                    & (F.col("unique_snapshot_count") == 6)
                    & (F.col("complete_snapshot_count") == 6)
                    & F.col("metric_id").isNotNull(),
                    F.lit(False),
                )
            )
            .count()
        )

        print("\n========== STREAMING SUMMARY ==========")
        print(f"Total metrics: {total_count}")
        print(f"Unique metric IDs: {unique_count}")
        print(f"Invalid windows: {invalid_count}")

        assert total_count == 1080
        assert unique_count == 1080
        assert invalid_count == 0

        summary_df = (
            metrics_df
            .groupBy("scenario_id", "junction_id")
            .agg(
                F.count("*").alias("window_count"),
                F.countDistinct("window_id").alias(
                    "unique_windows"
                ),
                F.min("window_id").alias("first_window"),
                F.max("window_id").alias("last_window"),
                F.max("max_queue_extent_m").alias(
                    "max_queue_m"
                ),
            )
            .orderBy("scenario_id", "junction_id")
        )

        summary_df.show(20, truncate=False)

        results = {
            (row["scenario_id"], row["junction_id"]): row
            for row in summary_df.collect()
        }

        expected_groups = {
            (scenario, junction)
            for scenario in ["S1", "S2", "S3"]
            for junction in ["K1", "K2", "K3"]
        }

        assert set(results) == expected_groups

        for row in results.values():
            assert row["window_count"] == 120
            assert row["unique_windows"] == 120
            assert row["first_window"] == 1
            assert row["last_window"] == 120

        assert math.isclose(
            results[("S2", "K1")]["max_queue_m"],
            114.26,
            abs_tol=0.01,
        )

        assert math.isclose(
            results[("S3", "K2")]["max_queue_m"],
            45.47,
            abs_tol=0.01,
        )

        # Compare streaming metrics with batch metrics.

        raw_traffic = read_topic(
            spark,
            "traffic.raw",
        )

        traffic_df = (
            raw_traffic
            .select(
                F.from_json(
                    F.col("value").cast("string"),
                    TRAFFIC_SCHEMA,
                ).alias("data")
            )
            .select("data.*")
            .filter(
                F.col("run_id").isin(REFERENCE_RUN_IDS)
            )
            .withColumn(
                "event_time",
                F.to_timestamp("event_time"),
            )
            .dropDuplicates()
        )

        expected_df = calculate_window_metrics(
            calculate_snapshot_metrics(traffic_df)
        ).cache()

        keys = [
            "run_id",
            "scenario_id",
            "seed",
            "control_mode",
            "junction_id",
            "window_id",
        ]

        actual_df = metrics_df.withColumn(
            "event_time",
            F.to_timestamp("event_time"),
        )

        assert expected_df.count() == 1080

        missing_columns = (
            set(expected_df.columns)
            - set(actual_df.columns)
        )

        assert not missing_columns, (
            f"Missing columns: {missing_columns}"
        )

        joined_df = (
            expected_df
            .withColumn("_expected", F.lit(True))
            .alias("expected")
            .join(
                actual_df
                .withColumn("_actual", F.lit(True))
                .alias("actual"),
                keys,
                "full_outer",
            )
        )

        mismatch = (
            F.col("expected._expected").isNull()
            | F.col("actual._actual").isNull()
        )

        for field in expected_df.schema.fields:
            name = field.name

            if name in keys:
                continue

            expected = F.col(f"expected.{name}")
            actual = F.col(f"actual.{name}")

            if field.dataType.typeName() in (
                "double",
                "float",
                "decimal",
            ):
                equal = (
                    (expected.isNull() & actual.isNull())
                    | F.coalesce(
                        F.abs(expected - actual) <= 1e-8,
                        F.lit(False),
                    )
                )
            else:
                equal = expected.eqNullSafe(actual)

            mismatch = mismatch | ~equal

        mismatch_count = (
            joined_df.filter(mismatch).count()
        )

        print(
            "Batch/streaming mismatches:",
            mismatch_count,
        )

        assert mismatch_count == 0

        print("\nALL STREAMING TESTS PASSED")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()