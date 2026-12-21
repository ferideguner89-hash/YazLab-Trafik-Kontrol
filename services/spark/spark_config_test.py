import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from spark_config import (
    get_default_config_dir,
    read_json_config,
    validate_lane_list,
    load_network_config,
    validate_window_config,
    load_streaming_config,
    load_window_config,
)


CONFIG_ENV_NAMES = (
    "MEASUREMENT_CONFIG_PATH",
    "PLAN_CATALOG_PATH",
    "STREAMING_CONFIG_PATH",
)


class SparkConfigTest(unittest.TestCase):

    def setUp(self):
        self.env_patch = patch.dict(os.environ)
        self.env_patch.start()
        self.addCleanup(self.env_patch.stop)

        for name in CONFIG_ENV_NAMES:
            os.environ.pop(name, None)

        self.temp_dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp_dir.cleanup)

        self.temp_path = Path(self.temp_dir.name)

    def write_json(self, filename, data):
        path = self.temp_path / filename

        with path.open(
            "w",
            encoding="utf-8",
        ) as file:
            json.dump(
                data,
                file,
                ensure_ascii=False,
            )

        return path

    def configure_network(
        self,
        measurement_config,
        catalog_junctions,
    ):
        measurement_path = self.write_json(
            "measurement.json",
            measurement_config,
        )

        catalog_path = self.write_json(
            "catalog.json",
            {
                "junctions": catalog_junctions,
            },
        )

        os.environ["MEASUREMENT_CONFIG_PATH"] = str(
            measurement_path
        )

        os.environ["PLAN_CATALOG_PATH"] = str(
            catalog_path
        )

    # ========================================================
    # Existing project configuration
    # ========================================================

    def test_default_config_directory_exists(self):
        config_dir = get_default_config_dir()

        self.assertTrue(config_dir.is_dir())

        for filename in (
            "ortak_olcum_tanimi.json",
            "sinyal_plan_katalogu_v2.json",
            "streaming_config.json",
        ):
            with self.subTest(filename=filename):
                self.assertTrue(
                    (config_dir / filename).is_file()
                )

    def test_existing_measurement_lane_counts(self):
        config = load_network_config()

        self.assertEqual(
            config["expected_lane_counts"],
            {
                "K1": 12,
                "K2": 9,
                "K3": 6,
            },
        )

    def test_existing_approach_lane_counts(self):
        config = load_network_config()

        counts = {
            junction_id: len(lanes)
            for junction_id, lanes
            in config["approach_lanes"].items()
        }

        self.assertEqual(
            counts,
            {
                "K1": 6,
                "K2": 3,
                "K3": 2,
            },
        )

    def test_existing_priority_lanes_are_subset(self):
        config = load_network_config()

        for junction_id, lanes in (
            config["approach_lanes"].items()
        ):
            with self.subTest(
                junction_id=junction_id
            ):
                self.assertTrue(
                    set(lanes).issubset(
                        config["measurement_lanes"][
                            junction_id
                        ]
                    )
                )

    # ========================================================
    # Lane list validation
    # ========================================================

    def test_valid_lane_list(self):
        result = validate_lane_list(
            ["lane_a", "lane_b"],
            "test_lanes",
        )

        self.assertEqual(
            result,
            ("lane_a", "lane_b"),
        )

    def test_empty_lane_list(self):
        with self.assertRaises(ValueError):
            validate_lane_list(
                [],
                "test_lanes",
            )

    def test_duplicate_lane_ids(self):
        with self.assertRaises(ValueError):
            validate_lane_list(
                ["lane_a", "lane_a"],
                "test_lanes",
            )

    def test_empty_lane_id(self):
        with self.assertRaises(ValueError):
            validate_lane_list(
                ["lane_a", ""],
                "test_lanes",
            )

    def test_whitespace_lane_id(self):
        with self.assertRaises(ValueError):
            validate_lane_list(
                ["lane_a", "   "],
                "test_lanes",
            )

    def test_numeric_lane_id(self):
        with self.assertRaises(ValueError):
            validate_lane_list(
                ["lane_a", 123],
                "test_lanes",
            )

    def test_invalid_lane_list_type(self):
        for value in (
            "lane_a",
            None,
            123,
            {"lane_a": True},
            ("lane_a",),
        ):
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    validate_lane_list(
                        value,
                        "test_lanes",
                    )

    # ========================================================
    # Alternative network and network integrity
    # ========================================================

    def test_alternative_network(self):
        self.configure_network(
            {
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
            },
            {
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
        )

        config = load_network_config()

        self.assertEqual(
            config["expected_lane_counts"],
            {
                "J_A": 3,
                "J_B": 2,
            },
        )

        self.assertEqual(
            config["measurement_lanes"],
            {
                "J_A": ("a_0", "a_1", "a_2"),
                "J_B": ("b_0", "b_1"),
            },
        )

        self.assertEqual(
            config["approach_lanes"],
            {
                "J_A": ("a_0", "a_1"),
                "J_B": ("b_1",),
            },
        )

    def test_single_junction_network(self):
        self.configure_network(
            {
                "CUSTOM": {
                    "measurement_lanes": [
                        "custom_0",
                    ],
                },
            },
            {
                "CUSTOM": {
                    "priority_measurement_lanes": [
                        "custom_0",
                    ],
                },
            },
        )

        config = load_network_config()

        self.assertEqual(
            config["expected_lane_counts"],
            {"CUSTOM": 1},
        )

    def test_priority_lane_outside_measurement(self):
        self.configure_network(
            {
                "J_A": {
                    "measurement_lanes": [
                        "a_0",
                        "a_1",
                    ],
                },
            },
            {
                "J_A": {
                    "priority_measurement_lanes": [
                        "foreign_lane",
                    ],
                },
            },
        )

        with self.assertRaises(ValueError):
            load_network_config()

    def test_mismatched_junction_ids(self):
        self.configure_network(
            {
                "J_A": {
                    "measurement_lanes": ["a_0"],
                },
            },
            {
                "J_B": {
                    "priority_measurement_lanes": [
                        "b_0",
                    ],
                },
            },
        )

        with self.assertRaises(ValueError):
            load_network_config()

    def test_empty_network(self):
        self.configure_network({}, {})

        with self.assertRaises(ValueError):
            load_network_config()

    def test_invalid_network_lane_lists(self):
        cases = (
            ([], ["a_0"]),
            (["a_0", "a_0"], ["a_0"]),
            (["a_0"], []),
            (["a_0"], ["a_0", "a_0"]),
        )

        for measured, priority in cases:
            with self.subTest(
                measured=measured,
                priority=priority,
            ):
                self.configure_network(
                    {
                        "J_A": {
                            "measurement_lanes": measured,
                        },
                    },
                    {
                        "J_A": {
                            "priority_measurement_lanes":
                                priority,
                        },
                    },
                )

                with self.assertRaises(ValueError):
                    load_network_config()

    # ========================================================
    # JSON and environment overrides
    # ========================================================

    def test_json_environment_override(self):
        path = self.write_json(
            "custom.json",
            {"custom_value": 42},
        )

        with patch.dict(
            os.environ,
            {"TEST_CONFIG_PATH": str(path)},
        ):
            result = read_json_config(
                "unused.json",
                "TEST_CONFIG_PATH",
            )

        self.assertEqual(
            result,
            {"custom_value": 42},
        )

    def test_invalid_json(self):
        path = self.temp_path / "invalid.json"

        path.write_text(
            "{invalid json",
            encoding="utf-8",
        )

        with patch.dict(
            os.environ,
            {"TEST_CONFIG_PATH": str(path)},
        ):
            with self.assertRaises(
                json.JSONDecodeError
            ):
                read_json_config(
                    "unused.json",
                    "TEST_CONFIG_PATH",
                )

    def test_missing_json_file(self):
        path = self.temp_path / "missing.json"

        with patch.dict(
            os.environ,
            {"TEST_CONFIG_PATH": str(path)},
        ):
            with self.assertRaises(
                FileNotFoundError
            ):
                read_json_config(
                    "unused.json",
                    "TEST_CONFIG_PATH",
                )

    def test_non_dictionary_json(self):
        path = self.write_json(
            "list.json",
            ["a", "b"],
        )

        with patch.dict(
            os.environ,
            {"TEST_CONFIG_PATH": str(path)},
        ):
            with self.assertRaises(ValueError):
                read_json_config(
                    "unused.json",
                    "TEST_CONFIG_PATH",
                )

    def test_utf8_bom_json(self):
        path = self.temp_path / "bom.json"

        path.write_text(
            json.dumps(
                {"description": "ölçüm"},
                ensure_ascii=False,
            ),
            encoding="utf-8-sig",
        )

        with patch.dict(
            os.environ,
            {"TEST_CONFIG_PATH": str(path)},
        ):
            result = read_json_config(
                "unused.json",
                "TEST_CONFIG_PATH",
            )

        self.assertEqual(
            result,
            {"description": "ölçüm"},
        )

    # ========================================================
    # Window configuration
    # ========================================================

    def test_existing_window_config(self):
        self.assertEqual(
            load_window_config(),
            {
                "sample_interval_s": 5,
                "window_size_s": 30,
                "expected_snapshot_count": 6,
            },
        )

    def test_valid_alternative_windows(self):
        cases = (
            (5, 30, 6),
            (5, 60, 12),
            (10, 30, 3),
            (2, 20, 10),
            (5, 5, 1),
        )

        for sample, window, expected in cases:
            with self.subTest(
                sample=sample,
                window=window,
            ):
                result = validate_window_config(
                    {
                        "sample_interval_s": sample,
                        "window_size_s": window,
                    }
                )

                self.assertEqual(
                    result,
                    {
                        "sample_interval_s": sample,
                        "window_size_s": window,
                        "expected_snapshot_count":
                            expected,
                    },
                )

    def test_non_divisible_window(self):
        with self.assertRaises(ValueError):
            validate_window_config(
                {
                    "sample_interval_s": 7,
                    "window_size_s": 30,
                }
            )

    def test_zero_sample_interval(self):
        with self.assertRaises(ValueError):
            validate_window_config(
                {
                    "sample_interval_s": 0,
                    "window_size_s": 30,
                }
            )

    def test_zero_window_size(self):
        with self.assertRaises(ValueError):
            validate_window_config(
                {
                    "sample_interval_s": 5,
                    "window_size_s": 0,
                }
            )

    def test_negative_window_parameters(self):
        for sample, window in (
            (-5, 30),
            (5, -30),
        ):
            with self.subTest(
                sample=sample,
                window=window,
            ):
                with self.assertRaises(ValueError):
                    validate_window_config(
                        {
                            "sample_interval_s": sample,
                            "window_size_s": window,
                        }
                    )

    def test_float_window_parameters(self):
        for sample, window in (
            (5.5, 30),
            (5, 30.0),
        ):
            with self.subTest(
                sample=sample,
                window=window,
            ):
                with self.assertRaises(ValueError):
                    validate_window_config(
                        {
                            "sample_interval_s": sample,
                            "window_size_s": window,
                        }
                    )

    def test_string_window_parameters(self):
        for sample, window in (
            ("5", 30),
            (5, "30"),
        ):
            with self.subTest(
                sample=sample,
                window=window,
            ):
                with self.assertRaises(ValueError):
                    validate_window_config(
                        {
                            "sample_interval_s": sample,
                            "window_size_s": window,
                        }
                    )

    def test_boolean_window_parameters(self):
        for sample, window in (
            (True, 30),
            (5, True),
        ):
            with self.subTest(
                sample=sample,
                window=window,
            ):
                with self.assertRaises(ValueError):
                    validate_window_config(
                        {
                            "sample_interval_s": sample,
                            "window_size_s": window,
                        }
                    )

    def test_sample_larger_than_window(self):
        with self.assertRaises(ValueError):
            validate_window_config(
                {
                    "sample_interval_s": 60,
                    "window_size_s": 30,
                }
            )

    def test_streaming_config_override(self):
        custom_config = {
            "metrics": {
                "sample_interval_s": 10,
                "window_size_s": 60,
            },
        }

        path = self.write_json(
            "custom_streaming.json",
            custom_config,
        )

        os.environ["STREAMING_CONFIG_PATH"] = str(
            path
        )

        self.assertEqual(
            load_streaming_config(),
            custom_config,
        )

        self.assertEqual(
            load_window_config(),
            {
                "sample_interval_s": 10,
                "window_size_s": 60,
                "expected_snapshot_count": 6,
            },
        )

    def test_invalid_streaming_config_override(self):
        path = self.write_json(
            "invalid_streaming.json",
            {
                "metrics": {
                    "sample_interval_s": 7,
                    "window_size_s": 30,
                },
            },
        )

        os.environ["STREAMING_CONFIG_PATH"] = str(
            path
        )

        with self.assertRaises(ValueError):
            load_streaming_config()


if __name__ == "__main__":
    unittest.main(verbosity=2)