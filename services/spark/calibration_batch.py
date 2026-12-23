import os
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from schemas import TRAFFIC_SCHEMA
from metrics import calculate_snapshot_metrics
from window_metrics import calculate_window_metrics


INPUT_DIR = os.environ.get(
    "CALIBRATION_INPUT_DIR",
    "/calibration",
)

OUTPUT_DIR = os.environ.get(
    "CALIBRATION_OUTPUT_DIR",
    "/calibration-output",
)

EXPECTED_RUNS = 13
EXPECTED_TRAFFIC_RECORDS = 252720
EXPECTED_SNAPSHOTS = 28080
EXPECTED_WINDOWS = 4680
EXPECTED_WINDOWS_PER_JUNCTION = 120


def require(condition, message):
    if not condition:
        raise ValueError(message)


def main():
    spark = (
        SparkSession.builder
        .appName("TrafficCalibrationBatch")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:
        traffic_files = sorted(
            Path(INPUT_DIR).rglob("*_traffic.jsonl")
        )

        require(
            len(traffic_files) == EXPECTED_RUNS,
            "Unexpected traffic file count",
        )

        print("\n========== INPUT DATA ==========")
        print("Traffic files:", len(traffic_files))

        traffic_df = (
            spark.read
            .schema(TRAFFIC_SCHEMA)
            .option("mode", "FAILFAST")
            .json([str(path) for path in traffic_files])
            .withColumn(
                "event_time",
                F.to_timestamp("event_time"),
            )
            .cache()
        )

        traffic_count = traffic_df.count()

        run_count = (
            traffic_df
            .select("run_id")
            .distinct()
            .count()
        )

        invalid_event_times = (
            traffic_df
            .filter(F.col("event_time").isNull())
            .count()
        )

        print("Traffic records:", traffic_count)
        print("Unique runs:", run_count)
        print("Invalid event times:", invalid_event_times)

        require(
            traffic_count == EXPECTED_TRAFFIC_RECORDS,
            "Unexpected traffic record count",
        )

        require(
            run_count == EXPECTED_RUNS,
            "Unexpected run count",
        )

        require(
            invalid_event_times == 0,
            "Invalid event timestamps",
        )

        # Existing snapshot calculation
        snapshot_df = calculate_snapshot_metrics(
            traffic_df
        ).cache()

        snapshot_count = snapshot_df.count()

        incomplete_snapshots = (
            snapshot_df
            .filter(
                ~F.coalesce(
                    F.col("snapshot_complete"),
                    F.lit(False),
                )
            )
            .count()
        )

        print("\n========== SNAPSHOT METRICS ==========")
        print("Total snapshots:", snapshot_count)
        print("Incomplete snapshots:", incomplete_snapshots)

        require(
            snapshot_count == EXPECTED_SNAPSHOTS,
            "Unexpected snapshot count",
        )

        require(
            incomplete_snapshots == 0,
            "Incomplete snapshots detected",
        )

        # Existing 30-second window calculation
        window_df = (
            calculate_window_metrics(snapshot_df)
            .withColumn("schema_version", F.lit(2))
            .cache()
        )

        window_count = window_df.count()

        incomplete_windows = (
            window_df
            .filter(
                ~F.coalesce(
                    F.col("window_complete"),
                    F.lit(False),
                )
            )
            .count()
        )

        print("\n========== WINDOW METRICS ==========")
        print("Total windows:", window_count)
        print("Incomplete windows:", incomplete_windows)

        require(
            window_count == EXPECTED_WINDOWS,
            "Unexpected window count",
        )

        require(
            incomplete_windows == 0,
            "Incomplete windows detected",
        )

        group_summary = (
            window_df
            .groupBy(
                "run_id",
                "scenario_id",
                "seed",
                "junction_id",
            )
            .agg(
                F.count("*").alias("window_count"),
                F.countDistinct("window_id").alias(
                    "unique_window_count"
                ),
                F.min("window_id").alias("first_window"),
                F.max("window_id").alias("last_window"),
            )
        )

        group_count = group_summary.count()

        invalid_groups = (
            group_summary
            .filter(
                (
                    F.col("window_count")
                    != EXPECTED_WINDOWS_PER_JUNCTION
                )
                | (
                    F.col("unique_window_count")
                    != EXPECTED_WINDOWS_PER_JUNCTION
                )
                | (F.col("first_window") != 1)
                | (F.col("last_window") != 120)
            )
            .count()
        )

        require(
            group_count == EXPECTED_RUNS * 3,
            "Unexpected junction group count",
        )

        require(
            invalid_groups == 0,
            "Invalid window sequences",
        )

        print("\n========== GROUP VALIDATION ==========")
        print("Junction groups:", group_count)
        print("Invalid groups:", invalid_groups)

        (
            group_summary
            .drop("run_id")
            .orderBy(
                "scenario_id",
                "seed",
                "junction_id",
            )
            .show(50, truncate=False)
        )

        # Separate calibration and validation datasets.
        calibration_df = window_df.filter(
            F.col("seed") == 42
        )

        validation_df = window_df.filter(
            F.col("seed").isin(43, 44)
        )

        calibration_count = calibration_df.count()
        validation_count = validation_df.count()

        require(
            calibration_count == 1080,
            "Unexpected calibration window count",
        )

        require(
            validation_count == 3600,
            "Unexpected validation window count",
        )

        require(
            calibration_count + validation_count
            == window_count,
            "Dataset split mismatch",
        )

        print("\n========== DATASET SPLIT ==========")
        print("Calibration windows:", calibration_count)
        print("Validation windows:", validation_count)

        # Save offline metrics outside the repository.
        for name, dataset in [
            ("calibration_metrics", calibration_df),
            ("validation_metrics", validation_df),
        ]:
            output_path = str(Path(OUTPUT_DIR) / name)

            (
                dataset
                .coalesce(1)
                .write
                .mode("errorifexists")
                .option("ignoreNullFields", "false")
                .json(output_path)
            )

            print("Saved:", output_path)

        print("\nALL CALIBRATION BATCH CHECKS PASSED")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()