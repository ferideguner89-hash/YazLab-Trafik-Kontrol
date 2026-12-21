import io
import unittest

from contextlib import redirect_stdout
from copy import deepcopy
from unittest.mock import patch

from services.decision import validation_analysis as validation

from services.decision.density import load_config

from services.decision.calibration_analysis import (
    summarize_density,
)


class ValidationDataTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.valid_metrics = []

        for scenario in sorted(validation.EXPECTED_SCENARIOS):
            for seed in sorted(validation.EXPECTED_SEEDS):
                run_id = f"test-{scenario}-{seed}"

                for junction in sorted(
                    validation.EXPECTED_JUNCTIONS
                ):
                    for window_id in range(1, 121):

                        cls.valid_metrics.append({
                            "schema_version": 2,
                            "run_id": run_id,
                            "scenario_id": scenario,
                            "seed": seed,
                            "junction_id": junction,
                            "control_mode": "fixed",
                            "plan_id": "fixed_offset45",
                            "window_id": window_id,
                            "window_complete": True,
                            "window_start_s": (
                                window_id - 1
                            ) * 30,
                            "window_end_s": window_id * 30,
                            "snapshot_count": 6,
                            "unique_snapshot_count": 6,
                            "complete_snapshot_count": 6,
                        })

    def setUp(self):
        self.metrics = deepcopy(self.valid_metrics)

    def validate(self):
        with redirect_stdout(io.StringIO()):
            return validation.validate_and_group(
                self.metrics
            )

    def assert_invalid(self, message):
        with self.assertRaisesRegex(ValueError, message):
            self.validate()

    def test_valid_dataset(self):
        groups = self.validate()

        self.assertEqual(len(self.metrics), 3600)
        self.assertEqual(len(groups), 30)

        self.assertTrue(
            all(len(group) == 120 for group in groups.values())
        )

    def test_seed_isolation(self):
        groups = self.validate()

        for (_, seed, _), metrics in groups.items():
            self.assertTrue(
                all(metric["seed"] == seed for metric in metrics)
            )

    def test_run_isolation(self):
        groups = self.validate()

        for metrics in groups.values():
            run_ids = {
                metric["run_id"]
                for metric in metrics
            }

            self.assertEqual(len(run_ids), 1)

    def test_missing_window(self):
        self.metrics.pop()

        self.assert_invalid(
            "Unexpected validation window count"
        )

    def test_extra_window(self):
        self.metrics.append(
            deepcopy(self.metrics[0])
        )

        self.assert_invalid(
            "Unexpected validation window count"
        )

    def test_duplicate_window(self):
        self.metrics[1] = deepcopy(self.metrics[0])

        self.assert_invalid("Duplicate window")

    def test_calibration_seed_rejected(self):
        self.metrics[0]["seed"] = 42

        self.assert_invalid(
            "Unexpected validation seeds"
        )

    def test_unexpected_scenario(self):
        self.metrics[0]["scenario_id"] = "MULTI_TEST"

        self.assert_invalid(
            "Unexpected validation scenarios"
        )

    def test_unknown_junction(self):
        self.metrics[0]["junction_id"] = "K99"

        self.assert_invalid("Unexpected junction")

    def test_old_schema_rejected(self):
        self.metrics[0]["schema_version"] = 1

        self.assert_invalid("Invalid validation metric")

    def test_incomplete_window_rejected(self):
        self.metrics[0]["window_complete"] = False

        self.assert_invalid("Invalid validation metric")

    def test_adaptive_data_rejected(self):
        self.metrics[0]["control_mode"] = "adaptive"

        self.assert_invalid("Invalid validation metric")

    def test_alternative_plan_rejected(self):
        self.metrics[0]["plan_id"] = "alternative"

        self.assert_invalid("Invalid validation metric")

    def test_empty_run_id(self):
        self.metrics[0]["run_id"] = ""

        self.assert_invalid("Invalid run ID")

    def test_invalid_window_id(self):
        self.metrics[0]["window_id"] = 0

        self.assert_invalid("Invalid window ID")

    def test_boolean_window_id(self):
        self.metrics[0]["window_id"] = True

        self.assert_invalid("Invalid window ID")

    def test_invalid_window_start(self):
        self.metrics[0]["window_start_s"] = 5

        self.assert_invalid("Invalid window structure")

    def test_invalid_window_end(self):
        self.metrics[0]["window_end_s"] = 35

        self.assert_invalid("Invalid window structure")

    def test_missing_snapshot(self):
        self.metrics[0]["snapshot_count"] = 5

        self.assert_invalid("Invalid window structure")

    def test_duplicate_snapshot(self):
        self.metrics[0]["unique_snapshot_count"] = 5

        self.assert_invalid("Invalid window structure")

    def test_incomplete_snapshot(self):
        self.metrics[0]["complete_snapshot_count"] = 5

        self.assert_invalid("Invalid window structure")

    def test_inconsistent_run_identity(self):
        self.metrics[0]["seed"] = 44

        self.assert_invalid("Inconsistent run identity")

    def test_unexpected_extra_run(self):
        self.metrics[0]["run_id"] = "unexpected-run"

        self.assert_invalid("Unexpected validation run count")


class CombinedDensityTests(unittest.TestCase):

    def test_all_nine_combinations(self):
        cases = [
            ("low", "low", "low"),
            ("low", "medium", "medium"),
            ("low", "high", "medium"),
            ("medium", "low", "medium"),
            ("medium", "medium", "medium"),
            ("medium", "high", "medium"),
            ("high", "low", "medium"),
            ("high", "medium", "medium"),
            ("high", "high", "high"),
        ]

        for junction, approach, expected in cases:
            with self.subTest(
                junction=junction,
                approach=approach,
            ):
                result = validation.combine_levels(
                    junction,
                    approach,
                )

                self.assertEqual(result, expected)


class DensityStreakTests(unittest.TestCase):

    def summarize(self, levels):
        return summarize_density(
            levels,
            required_streak=3,
            window_size=30,
        )

    def test_all_low(self):
        result = self.summarize({
            1: "low",
            2: "low",
            3: "low",
        })

        self.assertEqual(result["low"], 3)
        self.assertEqual(result["high"], 0)
        self.assertEqual(result["longest_high_streak"], 0)
        self.assertIsNone(result["first_trigger_window"])

    def test_two_high_no_trigger(self):
        result = self.summarize({
            1: "high",
            2: "high",
        })

        self.assertEqual(result["longest_high_streak"], 2)
        self.assertIsNone(result["first_trigger_window"])

    def test_three_high_trigger(self):
        result = self.summarize({
            1: "high",
            2: "high",
            3: "high",
        })

        self.assertEqual(result["first_trigger_window"], 3)
        self.assertEqual(result["first_trigger_time_s"], 90)
        self.assertEqual(result["longest_high_duration_s"], 90)

    def test_medium_resets_streak(self):
        result = self.summarize({
            1: "high",
            2: "high",
            3: "medium",
            4: "high",
            5: "high",
        })

        self.assertEqual(result["longest_high_streak"], 2)
        self.assertIsNone(result["first_trigger_window"])

    def test_low_resets_streak(self):
        result = self.summarize({
            1: "high",
            2: "high",
            3: "low",
            4: "high",
        })

        self.assertEqual(result["longest_high_streak"], 2)
        self.assertIsNone(result["first_trigger_window"])

    def test_missing_window_resets_streak(self):
        result = self.summarize({
            1: "high",
            2: "high",
            4: "high",
        })

        self.assertEqual(result["longest_high_streak"], 2)
        self.assertIsNone(result["first_trigger_window"])

    def test_unsorted_windows(self):
        result = self.summarize({
            3: "high",
            1: "high",
            2: "high",
        })

        self.assertEqual(result["first_trigger_window"], 3)

    def test_delayed_trigger(self):
        result = self.summarize({
            1: "low",
            2: "medium",
            3: "high",
            4: "high",
            5: "high",
        })

        self.assertEqual(result["first_high_window"], 3)
        self.assertEqual(result["first_trigger_window"], 5)
        self.assertEqual(result["first_trigger_time_s"], 150)

    def test_first_trigger_preserved(self):
        result = self.summarize({
            1: "high",
            2: "high",
            3: "high",
            4: "low",
            5: "high",
            6: "high",
            7: "high",
            8: "high",
        })

        self.assertEqual(result["first_trigger_window"], 3)
        self.assertEqual(result["longest_high_streak"], 4)

    def test_density_percentages(self):
        result = self.summarize({
            1: "low",
            2: "medium",
            3: "high",
            4: "high",
        })

        self.assertEqual(result["low_pct"], 25.0)
        self.assertEqual(result["medium_pct"], 25.0)
        self.assertEqual(result["high_pct"], 50.0)


class FrozenConfigurationTests(unittest.TestCase):

    def test_frozen_configuration_valid(self):
        with redirect_stdout(io.StringIO()):
            config = validation.verify_frozen_config()

        self.assertFalse(config["control"]["enabled"])

        self.assertFalse(
            config["control"]["junctions"]["K3"]["enabled"]
        )

    def test_modified_frozen_hash_rejected(self):
        with patch.object(
            validation,
            "sha256_file",
            return_value="INVALID_HASH",
        ):
            with self.assertRaisesRegex(
                ValueError,
                "Frozen configuration hash mismatch",
            ):
                validation.verify_frozen_config()

    def test_modified_current_hash_rejected(self):
        with patch.object(
            validation,
            "sha256_file",
            side_effect=[
                validation.EXPECTED_CONFIG_HASH,
                "MODIFIED_HASH",
            ],
        ):
            with self.assertRaisesRegex(
                ValueError,
                "Current configuration differs",
            ):
                validation.verify_frozen_config()

    def test_modified_policy_rejected(self):
        with validation.POLICY_PATH.open(
            "r",
            encoding="utf-8-sig",
        ) as file:
            policy = validation.json.load(file)

        policy["high_policy"] = "APPROACH_ONLY"

        with patch.object(
            validation.json,
            "load",
            return_value=policy,
        ), patch.object(
            validation,
            "load_config",
            return_value=load_config(validation.CONFIG_PATH),
        ):
            with self.assertRaisesRegex(
                ValueError,
                "Unexpected control policy",
            ):
                validation.verify_frozen_config()


class GroupAnalysisTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.config = load_config(validation.CONFIG_PATH)

    def make_metric(self, window_id, junction_high, approach_high):
        return {
            "schema_version": 2,
            "window_complete": True,
            "run_id": "synthetic-unit-test",
            "junction_id": "K1",
            "window_id": window_id,

            "avg_queue_extent_m": (
                40.0 if junction_high else 0.0
            ),
            "avg_occupancy_pct": (
                10.0 if junction_high else 0.0
            ),
            "avg_halting_count": (
                8.0 if junction_high else 0.0
            ),

            "approach_avg_queue_m": (
                40.0 if approach_high else 0.0
            ),
            "approach_avg_occupancy_pct": (
                20.0 if approach_high else 0.0
            ),
            "approach_avg_halting_count": (
                8.0 if approach_high else 0.0
            ),
        }

    def test_both_high_trigger(self):
        metrics = [
            self.make_metric(i, True, True)
            for i in range(1, 4)
        ]

        result = validation.analyze_group(
            metrics,
            self.config,
        )

        combined = result["summaries"]["both_high"]

        self.assertEqual(combined["high"], 3)
        self.assertEqual(combined["first_trigger_window"], 3)
        self.assertEqual(result["agreement_pct"], 100.0)

    def test_approach_only_high_no_combined_trigger(self):
        metrics = [
            self.make_metric(i, False, True)
            for i in range(1, 4)
        ]

        result = validation.analyze_group(
            metrics,
            self.config,
        )

        self.assertEqual(
            result["summaries"]["approach"]["high"],
            3,
        )

        self.assertEqual(
            result["summaries"]["both_high"]["high"],
            0,
        )

        self.assertIsNone(
            result["summaries"]["both_high"][
                "first_trigger_window"
            ]
        )

    def test_junction_only_high_no_combined_trigger(self):
        metrics = [
            self.make_metric(i, True, False)
            for i in range(1, 4)
        ]

        result = validation.analyze_group(
            metrics,
            self.config,
        )

        self.assertEqual(
            result["summaries"]["junction"]["high"],
            3,
        )

        self.assertEqual(
            result["summaries"]["both_high"]["medium"],
            3,
        )

        self.assertIsNone(
            result["summaries"]["both_high"][
                "first_trigger_window"
            ]
        )

    def test_both_low(self):
        metrics = [
            self.make_metric(i, False, False)
            for i in range(1, 4)
        ]

        result = validation.analyze_group(
            metrics,
            self.config,
        )

        self.assertEqual(
            result["summaries"]["both_high"]["low"],
            3,
        )

    def test_invalid_indicator_rejected(self):
        metric = self.make_metric(1, True, True)

        metric["avg_queue_extent_m"] = -1.0

        with self.assertRaisesRegex(
            ValueError,
            "Invalid density result",
        ):
            validation.analyze_group(
                [metric],
                self.config,
            )


if __name__ == "__main__":
    unittest.main(verbosity=2)