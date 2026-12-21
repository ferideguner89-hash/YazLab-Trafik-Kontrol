import json
import os
import tempfile
import unittest

from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from schemas import TRAFFIC_SCHEMA

from spark_config import (
    load_network_config,
    load_window_config,
)

from metrics import calculate_snapshot_metrics
from window_metrics import calculate_window_metrics


# ============================================================
# Synthetic network configuration
# ============================================================

MEASUREMENT_CONFIG = {
    "J_A": {
        "measurement_lanes": [
            "a_0",
            "a_1",
            "a_2",
        ],
    },
    "J_B": {
        "measurement_lanes": [
            "b_0",
            "b_1",
        ],
    },
}


PLAN_CATALOG = {
    "junctions": {
        "J_A": {
            "priority_measurement_lanes": [
                "a_0",
                "a_1",
            ],
        },
        "J_B": {
            "priority_measurement_lanes": [
                "b_1",
            ],
        },
    },
}


STREAMING_CONFIG = {
    "metrics": {
        "sample_interval_s": 10,
        "window_size_s": 40,
    },
}


# ============================================================
# Synthetic traffic data
# ============================================================

LANE_VALUES = {
    "a_0": (2, 1, 10.0, 20.0, 20.0, 10.0),
    "a_1": (3, 2, 4.0, 30.0, 40.0, 20.0),
    "a_2": (5, 0, 8.0, 10.0, 10.0, 0.0),
    "b_0": (4, 1, 6.0, 12.0, 30.0, 8.0),
    "b_1": (2, 2, 2.0, 18.0, 50.0, 15.0),
}


BASE_TIME = datetime(
    2026,
    1,
    1,
    tzinfo=timezone.utc,
)


def make_lane_record(
    run_id,
    junction_id,
    lane_id,
    simulation_time,
):
    (
        vehicle_count,
        halting_count,
        mean_speed,
        waiting_time,
        occupancy,
        queue_extent,
    ) = LANE_VALUES[lane_id]

    event_time = (
        BASE_TIME
        + timedelta(seconds=simulation_time)
    )

    return {
        "schema_version": 1,
        "run_id": run_id,
        "scenario_id": "SYNTHETIC",
        "seed": 42,
        "control_mode": "fixed",
        "plan_id": "synthetic_plan",
        "simulation_time": simulation_time,
        "event_time": event_time.isoformat(),
        "junction_id": junction_id,
        "lane_id": lane_id,
        "vehicle_count": vehicle_count,
        "halting_count": halting_count,
        "mean_speed_mps": mean_speed,
        "waiting_time_s": waiting_time,
        "occupancy_raw_ratio": occupancy / 100.0,
        "occupancy_pct": occupancy,
        "lane_length_m": 100.0,
        "queue_extent_m": queue_extent,
    }


def make_snapshot(
    run_id,
    junction_id,
    simulation_time,
):
    return [
        make_lane_record(
            run_id,
            junction_id,
            lane_id,
            simulation_time,
        )
        for lane_id in MEASUREMENT_CONFIG[
            junction_id
        ]["measurement_lanes"]
    ]


def make_window(
    run_id,
    junction_id,
    times=(10, 20, 30, 40),
):
    rows = []

    for simulation_time in times:
        rows.extend(
            make_snapshot(
                run_id,
                junction_id,
                simulation_time,
            )
        )

    return rows


def write_json(path, data):
    with path.open(
        "w",
        encoding="utf-8",
    ) as file:
        json.dump(data, file)


# ============================================================
# Spark tests
# ============================================================

class ConfigurableMetricsTest(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        temp_dir = tempfile.TemporaryDirectory()
        cls.addClassCleanup(temp_dir.cleanup)

        temp_path = Path(temp_dir.name)

        measurement_path = (
            temp_path / "measurement.json"
        )

        catalog_path = (
            temp_path / "catalog.json"
        )

        streaming_path = (
            temp_path / "streaming.json"
        )

        write_json(
            measurement_path,
            MEASUREMENT_CONFIG,
        )

        write_json(
            catalog_path,
            PLAN_CATALOG,
        )

        write_json(
            streaming_path,
            STREAMING_CONFIG,
        )

        with patch.dict(
            os.environ,
            {
                "MEASUREMENT_CONFIG_PATH":
                    str(measurement_path),
                "PLAN_CATALOG_PATH":
                    str(catalog_path),
                "STREAMING_CONFIG_PATH":
                    str(streaming_path),
            },
        ):
            cls.network_config = (
                load_network_config()
            )

            cls.window_config = (
                load_window_config()
            )

        cls.spark = (
            SparkSession.builder
            .appName("ConfigurableMetricsTest")
            .master("local[2]")
            .config(
                "spark.sql.session.timeZone",
                "UTC",
            )
            .config(
                "spark.sql.shuffle.partitions",
                "4",
            )
            .config(
                "spark.ui.enabled",
                "false",
            )
            .getOrCreate()
        )

        cls.addClassCleanup(cls.spark.stop)

        cls.spark.sparkContext.setLogLevel(
            "WARN"
        )

        rows = []

        # ----------------------------------------------------
        # Valid alternative network: two complete windows
        # ----------------------------------------------------

        for junction_id in ("J_A", "J_B"):
            rows.extend(
                make_window(
                    "valid_network",
                    junction_id,
                    times=(
                        10, 20, 30, 40,
                        50, 60, 70, 80,
                    ),
                )
            )

        # ----------------------------------------------------
        # Missing measurement lane
        # ----------------------------------------------------

        missing_lane = make_snapshot(
            "missing_lane",
            "J_A",
            10,
        )

        rows.extend(missing_lane[:-1])

        # ----------------------------------------------------
        # Duplicate measurement lane
        # ----------------------------------------------------

        duplicate_lane = make_snapshot(
            "duplicate_lane",
            "J_A",
            10,
        )

        duplicate_lane.append(
            duplicate_lane[0].copy()
        )

        rows.extend(duplicate_lane)

        # ----------------------------------------------------
        # Additional foreign lane
        # ----------------------------------------------------

        foreign_lane = make_snapshot(
            "foreign_lane",
            "J_A",
            10,
        )

        extra_record = foreign_lane[-1].copy()
        extra_record["lane_id"] = "foreign_0"

        foreign_lane.append(extra_record)

        rows.extend(foreign_lane)

        # ----------------------------------------------------
        # Correct count but wrong lane identity
        # ----------------------------------------------------

        wrong_identity = make_snapshot(
            "wrong_identity",
            "J_A",
            10,
        )

        wrong_identity[-1]["lane_id"] = (
            "foreign_0"
        )

        rows.extend(wrong_identity)

        # ----------------------------------------------------
        # Unknown junction
        # ----------------------------------------------------

        unknown_junction = make_snapshot(
            "unknown_junction",
            "J_A",
            10,
        )

        for record in unknown_junction:
            record["junction_id"] = "UNKNOWN"

        rows.extend(unknown_junction)

        # ----------------------------------------------------
        # Missing snapshot in window
        # ----------------------------------------------------

        rows.extend(
            make_window(
                "missing_snapshot",
                "J_A",
                times=(10, 20, 40),
            )
        )

        # ----------------------------------------------------
        # Invalid snapshot inside an otherwise full window
        # ----------------------------------------------------

        invalid_snapshot = make_window(
            "invalid_snapshot",
            "J_A",
        )

        for record in invalid_snapshot:
            if (
                record["simulation_time"] == 20
                and record["lane_id"] == "a_2"
            ):
                record["lane_id"] = "foreign_0"

        rows.extend(invalid_snapshot)

        # ----------------------------------------------------
        # Misaligned snapshot
        # ----------------------------------------------------

        rows.extend(
            make_window(
                "misaligned_snapshot",
                "J_A",
                times=(10, 20, 31, 40),
            )
        )

        # ----------------------------------------------------
        # Execute real Spark calculations
        # ----------------------------------------------------

        traffic_df = (
            cls.spark.createDataFrame(
                rows,
                schema=TRAFFIC_SCHEMA,
            )
            .withColumn(
                "event_time",
                F.to_timestamp("event_time"),
            )
        )

        snapshot_df = (
            calculate_snapshot_metrics(
                traffic_df,
                network_config=cls.network_config,
            )
            .cache()
        )

        cls.addClassCleanup(
            snapshot_df.unpersist
        )

        snapshot_rows = snapshot_df.collect()

        cls.snapshots = {
            (
                row["run_id"],
                row["junction_id"],
                row["simulation_time"],
            ): row
            for row in snapshot_rows
        }

        if len(cls.snapshots) != len(snapshot_rows):
            raise AssertionError(
                "Duplicate snapshot result keys"
            )

        window_df = calculate_window_metrics(
            snapshot_df,
            window_config=cls.window_config,
        )

        window_rows = window_df.collect()

        cls.windows = {
            (
                row["run_id"],
                row["junction_id"],
                row["window_id"],
            ): row
            for row in window_rows
        }

        if len(cls.windows) != len(window_rows):
            raise AssertionError(
                "Duplicate window result keys"
            )

    def snapshot(
        self,
        run_id,
        junction_id="J_A",
        simulation_time=10,
    ):
        return self.snapshots[
            (
                run_id,
                junction_id,
                simulation_time,
            )
        ]

    def window(
        self,
        run_id,
        junction_id="J_A",
        window_id=1,
    ):
        return self.windows[
            (
                run_id,
                junction_id,
                window_id,
            )
        ]

    # ========================================================
    # T01 - Alternative junction IDs
    # ========================================================

    def test_01_alternative_junction_ids(self):
        keys = {
            (junction_id, simulation_time)
            for run_id, junction_id, simulation_time
            in self.snapshots
            if run_id == "valid_network"
        }

        expected = {
            (junction_id, simulation_time)
            for junction_id in ("J_A", "J_B")
            for simulation_time in range(
                10, 81, 10
            )
        }

        self.assertEqual(keys, expected)

    # ========================================================
    # T02 - Dynamic measurement lane counts
    # ========================================================

    def test_02_dynamic_measurement_counts(self):
        for junction_id, expected in (
            ("J_A", 3),
            ("J_B", 2),
        ):
            with self.subTest(
                junction_id=junction_id
            ):
                row = self.snapshot(
                    "valid_network",
                    junction_id,
                )

                self.assertEqual(
                    row["expected_lane_count"],
                    expected,
                )

                self.assertEqual(
                    row["measured_lane_count"],
                    expected,
                )

                self.assertEqual(
                    row["record_count"],
                    expected,
                )

    # ========================================================
    # T03 - Dynamic approach lane counts
    # ========================================================

    def test_03_dynamic_approach_counts(self):
        for junction_id, expected in (
            ("J_A", 2),
            ("J_B", 1),
        ):
            with self.subTest(
                junction_id=junction_id
            ):
                row = self.snapshot(
                    "valid_network",
                    junction_id,
                )

                self.assertEqual(
                    row["expected_approach_lane_count"],
                    expected,
                )

                self.assertEqual(
                    row["approach_lane_count"],
                    expected,
                )

    # ========================================================
    # T04 - Complete snapshots
    # ========================================================

    def test_04_complete_snapshots(self):
        for key, row in self.snapshots.items():
            if key[0] == "valid_network":
                with self.subTest(key=key):
                    self.assertIs(
                        row["snapshot_complete"],
                        True,
                    )

    # ========================================================
    # T05 - Missing lane
    # ========================================================

    def test_05_missing_lane(self):
        row = self.snapshot("missing_lane")

        self.assertEqual(
            row["measured_lane_count"],
            2,
        )

        self.assertIs(
            row["snapshot_complete"],
            False,
        )

    # ========================================================
    # T06 - Duplicate lane
    # ========================================================

    def test_06_duplicate_lane(self):
        row = self.snapshot("duplicate_lane")

        self.assertEqual(
            row["record_count"],
            4,
        )

        self.assertEqual(
            row["measured_lane_count"],
            3,
        )

        self.assertIs(
            row["snapshot_complete"],
            False,
        )

    # ========================================================
    # T07 - Foreign lane
    # ========================================================

    def test_07_foreign_lane(self):
        row = self.snapshot("foreign_lane")

        self.assertEqual(
            row["record_count"],
            4,
        )

        self.assertIs(
            row["snapshot_complete"],
            False,
        )

    # ========================================================
    # T08 - Wrong lane identity with correct counts
    # ========================================================

    def test_08_wrong_lane_identity(self):
        row = self.snapshot("wrong_identity")

        self.assertEqual(
            row["record_count"],
            3,
        )

        self.assertEqual(
            row["measured_lane_count"],
            3,
        )

        self.assertEqual(
            row["approach_lane_count"],
            2,
        )

        self.assertIs(
            row["snapshot_complete"],
            False,
        )

    # ========================================================
    # T09 - Unknown junction
    # ========================================================

    def test_09_unknown_junction(self):
        row = self.snapshot(
            "unknown_junction",
            "UNKNOWN",
        )

        self.assertIsNone(
            row["expected_lane_count"]
        )

        self.assertIs(
            row["snapshot_complete"],
            False,
        )

    # ========================================================
    # T10 - Alternative window size
    # ========================================================

    def test_10_alternative_window_size(self):
        for key, row in self.windows.items():
            if key[0] == "valid_network":
                with self.subTest(key=key):
                    self.assertEqual(
                        row["window_end_s"]
                        - row["window_start_s"],
                        40,
                    )

    # ========================================================
    # T11 - Dynamic snapshot count
    # ========================================================

    def test_11_dynamic_snapshot_count(self):
        for key, row in self.windows.items():
            if key[0] == "valid_network":
                with self.subTest(key=key):
                    for field in (
                        "expected_snapshot_count",
                        "snapshot_count",
                        "unique_snapshot_count",
                        "complete_snapshot_count",
                        "aligned_snapshot_count",
                    ):
                        self.assertEqual(
                            row[field],
                            4,
                        )

    # ========================================================
    # T12 - Window start and end times
    # ========================================================

    def test_12_window_start_and_end(self):
        for junction_id in ("J_A", "J_B"):
            for window_id in (1, 2):
                row = self.window(
                    "valid_network",
                    junction_id,
                    window_id,
                )

                self.assertEqual(
                    row["window_start_s"],
                    (window_id - 1) * 40,
                )

                self.assertEqual(
                    row["window_end_s"],
                    window_id * 40,
                )

    # ========================================================
    # T13 - Complete windows
    # ========================================================

    def test_13_complete_windows(self):
        valid_windows = [
            row
            for key, row in self.windows.items()
            if key[0] == "valid_network"
        ]

        self.assertEqual(
            len(valid_windows),
            4,
        )

        for row in valid_windows:
            self.assertIs(
                row["window_complete"],
                True,
            )

    # ========================================================
    # T14 - Missing snapshot
    # ========================================================

    def test_14_missing_snapshot(self):
        row = self.window(
            "missing_snapshot"
        )

        self.assertEqual(
            row["snapshot_count"],
            3,
        )

        self.assertEqual(
            row["expected_snapshot_count"],
            4,
        )

        self.assertIs(
            row["window_complete"],
            False,
        )

    # ========================================================
    # T15 - Invalid snapshot inside window
    # ========================================================

    def test_15_invalid_snapshot(self):
        snapshot = self.snapshot(
            "invalid_snapshot",
            simulation_time=20,
        )

        self.assertIs(
            snapshot["snapshot_complete"],
            False,
        )

        row = self.window(
            "invalid_snapshot"
        )

        self.assertEqual(
            row["snapshot_count"],
            4,
        )

        self.assertEqual(
            row["complete_snapshot_count"],
            3,
        )

        self.assertIs(
            row["window_complete"],
            False,
        )

    # ========================================================
    # T16 - Misaligned snapshot
    # ========================================================

    def test_16_misaligned_snapshot(self):
        row = self.window(
            "misaligned_snapshot"
        )

        self.assertEqual(
            row["snapshot_count"],
            4,
        )

        self.assertEqual(
            row["complete_snapshot_count"],
            4,
        )

        self.assertEqual(
            row["aligned_snapshot_count"],
            3,
        )

        self.assertIs(
            row["window_complete"],
            False,
        )

    # ========================================================
    # T17 - Window boundary assignment
    # ========================================================

    def test_17_window_boundaries(self):
        for junction_id in ("J_A", "J_B"):
            first = self.window(
                "valid_network",
                junction_id,
                1,
            )

            second = self.window(
                "valid_network",
                junction_id,
                2,
            )

            self.assertEqual(
                first["first_simulation_time"],
                10,
            )

            self.assertEqual(
                first["last_simulation_time"],
                40,
            )

            self.assertEqual(
                second["first_simulation_time"],
                50,
            )

            self.assertEqual(
                second["last_simulation_time"],
                80,
            )

    # ========================================================
    # T18 - Vehicle-weighted speed
    # ========================================================

    def test_18_average_speed(self):
        for junction_id, expected in (
            ("J_A", 7.2),
            ("J_B", 28.0 / 6.0),
        ):
            with self.subTest(
                junction_id=junction_id
            ):
                snapshot = self.snapshot(
                    "valid_network",
                    junction_id,
                )

                window = self.window(
                    "valid_network",
                    junction_id,
                )

                self.assertAlmostEqual(
                    snapshot["avg_speed_mps"],
                    expected,
                    places=9,
                )

                self.assertAlmostEqual(
                    window["avg_speed_mps"],
                    expected,
                    places=9,
                )

    # ========================================================
    # T19 - Vehicle-weighted waiting time
    # ========================================================

    def test_19_average_waiting_time(self):
        for junction_id, total, average in (
            ("J_A", 60.0, 6.0),
            ("J_B", 30.0, 5.0),
        ):
            with self.subTest(
                junction_id=junction_id
            ):
                snapshot = self.snapshot(
                    "valid_network",
                    junction_id,
                )

                window = self.window(
                    "valid_network",
                    junction_id,
                )

                self.assertAlmostEqual(
                    snapshot["total_waiting_time_s"],
                    total,
                    places=9,
                )

                self.assertAlmostEqual(
                    window["avg_total_waiting_time_s"],
                    total,
                    places=9,
                )

                self.assertAlmostEqual(
                    window["avg_waiting_time_s"],
                    average,
                    places=9,
                )

    # ========================================================
    # T20 - Approach metrics
    # ========================================================

    def test_20_approach_metrics(self):
        cases = (
            ("J_A", 5, 3, 30.0, 20.0),
            ("J_B", 2, 2, 50.0, 15.0),
        )

        for (
            junction_id,
            vehicles,
            halting,
            occupancy,
            queue,
        ) in cases:
            with self.subTest(
                junction_id=junction_id
            ):
                snapshot = self.snapshot(
                    "valid_network",
                    junction_id,
                )

                window = self.window(
                    "valid_network",
                    junction_id,
                )

                self.assertEqual(
                    snapshot["approach_vehicle_count"],
                    vehicles,
                )

                self.assertEqual(
                    snapshot["approach_halting_count"],
                    halting,
                )

                self.assertAlmostEqual(
                    snapshot["approach_avg_occupancy_pct"],
                    occupancy,
                    places=9,
                )

                self.assertAlmostEqual(
                    snapshot["approach_max_queue_m"],
                    queue,
                    places=9,
                )

                self.assertAlmostEqual(
                    window["approach_avg_vehicle_count"],
                    vehicles,
                    places=9,
                )

                self.assertAlmostEqual(
                    window["approach_avg_halting_count"],
                    halting,
                    places=9,
                )

                self.assertAlmostEqual(
                    window["approach_avg_occupancy_pct"],
                    occupancy,
                    places=9,
                )

                self.assertAlmostEqual(
                    window["approach_max_queue_m"],
                    queue,
                    places=9,
                )


if __name__ == "__main__":
    unittest.main(verbosity=2)