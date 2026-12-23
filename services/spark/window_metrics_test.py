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

REFERENCE_RUN_IDS = [
    "5a191c4d-3e6f-4171-9768-c375f174621a",
    "8c2003da-dd8b-4e95-a7e0-25adfddc25e2",
    "c6c4859c-ae56-4708-8d61-de46dc49a91a",
]

def test_synthetic_waiting_time(spark):

    test_cases = [
        (
            "normal",
            [2, 2, 2, 2, 2, 2],
            [20.0, 20.0, 20.0, 20.0, 20.0, 20.0],
            10.0,
            20.0,
        ),
        (
            "congested",
            [3, 3, 4, 4, 3, 3],
            [90.0, 90.0, 120.0, 120.0, 90.0, 90.0],
            30.0,
            100.0,
        ),
        (
            "empty",
            [0, 0, 0, 0, 0, 0],
            [0.0, 0.0, 0.0, 0.0, 0.0, 0.0],
            None,
            0.0,
        ),
        (
            "no_waiting",
            [1, 2, 1, 2, 2, 2],
            [0.0, 0.0, 0.0, 0.0, 0.0, 0.0],
            0.0,
            0.0,
        ),
        (
            "variable_vehicle_count",
            [1, 4, 0, 2, 3, 0],
            [30.0, 20.0, 0.0, 10.0, 40.0, 0.0],
            10.0,
            100.0 / 6.0,
        ),
    ]

    rows = []

    for case_id, counts, waits, _, _ in test_cases:

        for index in range(6):

            vehicle_count = counts[index]

            rows.append({
                "run_id": case_id,
                "scenario_id": "SYNTHETIC",
                "seed": 42,
                "control_mode": "fixed",
                "junction_id": "K1",
                "simulation_time": (index + 1) * 5,
                "event_time": (
                    f"2026-01-01T00:00:{(index + 1) * 5:02d}Z"
                ),
                "plan_id": "fixed_offset45",
                "snapshot_complete": True,
                "total_vehicle_count": vehicle_count,
                "total_halting_count": 0,
                "avg_speed_mps": (
                    5.0 if vehicle_count > 0 else None
                ),
                "avg_occupancy_pct": 0.0,
                "total_waiting_time_s": waits[index],
                "max_queue_extent_m": 0.0,
                "approach_vehicle_count": vehicle_count,
                "approach_halting_count": 0,
                "approach_avg_occupancy_pct": 0.0,
                "approach_max_queue_m": 0.0,
            })

    synthetic_df = (
        spark.createDataFrame(rows)
        .withColumn(
            "event_time",
            F.to_timestamp("event_time"),
        )
    )

    results = {
        row["run_id"]: row
        for row in calculate_window_metrics(
            synthetic_df
        ).collect()
    }

    assert len(results) == 5

    print("\n========== SYNTHETIC WAITING TESTS ==========")

    for case_id, _, _, expected, expected_total in test_cases:

        row = results[case_id]

        assert row["window_complete"] is True
        assert row["snapshot_count"] == 6
        assert row["window_id"] == 1

        actual = row["avg_waiting_time_s"]

        if expected is None:
            assert actual is None, (
                f"{case_id}: expected null, got {actual}"
            )
        else:
            assert actual is not None

            assert math.isclose(
                actual,
                expected,
                rel_tol=1e-9,
                abs_tol=1e-9,
            ), (
                f"{case_id}: expected {expected}, got {actual}"
            )

        assert math.isclose(
            row["avg_total_waiting_time_s"],
            expected_total,
            rel_tol=1e-9,
            abs_tol=1e-9,
        ), f"{case_id}: average total waiting mismatch"

        print(
            f"{case_id}: "
            f"expected={expected}, actual={actual} | PASSED"
        )

    print("ALL SYNTHETIC WAITING TESTS PASSED")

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
            .filter(F.col("run_id").isin(REFERENCE_RUN_IDS))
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

        # Validate vehicle-weighted waiting time

        expected_waiting_df = (
            snapshot_df
            .withColumn(
                "window_id",
                (
                    F.floor(
                        (F.col("simulation_time") - 1) / 30
                    ) + 1
                ).cast("int"),
            )
            .groupBy(
                "run_id",
                "scenario_id",
                "seed",
                "control_mode",
                "junction_id",
                "window_id",
            )
            .agg(
                F.sum("total_vehicle_count").alias(
                    "reference_vehicle_count"
                ),
                F.sum("total_waiting_time_s").alias(
                    "reference_waiting_sum"
                ),
                F.avg("total_waiting_time_s").alias(
                    "reference_avg_total_waiting"
                ),
            )
            .withColumn(
                "reference_avg_waiting",
                F.when(
                    F.col("reference_vehicle_count") > 0,
                    F.col("reference_waiting_sum")
                    / F.col("reference_vehicle_count"),
                ).otherwise(F.lit(None).cast("double")),
            )
        )

        waiting_validation_df = window_df.join(
            expected_waiting_df,
            on=[
                "run_id",
                "scenario_id",
                "seed",
                "control_mode",
                "junction_id",
                "window_id",
            ],
            how="inner",
        ).cache()

        assert waiting_validation_df.count() == 1080

        waiting_mismatches = (
            waiting_validation_df
            .filter(
                ~F.col("avg_waiting_time_s").eqNullSafe(
                    F.col("reference_avg_waiting")
                )
                | ~F.col("avg_total_waiting_time_s").eqNullSafe(
                    F.col("reference_avg_total_waiting")
                )
            )
            .count()
        )

        empty_windows = (
            waiting_validation_df
            .filter(F.col("reference_vehicle_count") == 0)
            .count()
        )

        invalid_empty_windows = (
            waiting_validation_df
            .filter(
                (F.col("reference_vehicle_count") == 0)
                & F.col("avg_waiting_time_s").isNotNull()
            )
            .count()
        )

        invalid_nonempty_windows = (
            waiting_validation_df
            .filter(
                (F.col("reference_vehicle_count") > 0)
                & (
                    F.col("avg_waiting_time_s").isNull()
                    | (F.col("avg_waiting_time_s") < 0)
                )
            )
            .count()
        )

        print("\n========== WAITING TIME VALIDATION ==========")

        print(f"Waiting mismatches: {waiting_mismatches}")
        print(f"Empty windows: {empty_windows}")
        print(f"Invalid empty windows: {invalid_empty_windows}")
        print(f"Invalid nonempty windows: {invalid_nonempty_windows}")

        assert waiting_mismatches == 0
        assert empty_windows > 0
        assert invalid_empty_windows == 0
        assert invalid_nonempty_windows == 0

        print("WAITING TIME VALIDATION PASSED")
        test_synthetic_waiting_time(spark)
        print("\nALL WINDOW METRICS TESTS PASSED")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()