import unittest

from copy import deepcopy

from .density import load_config, classify_traffic_density
from .density_message import build_density_message


EXPECTED_FIELDS = {
    "metric_id",
    "run_id",
    "scenario_id",
    "seed",
    "junction_id",
    "window_id",
    "window_end_s",
    "plan_id",
    "source_produced_at_utc",
    "metrics_generated_at_utc",
    "valid",
    "junction_density_level",
    "approach_density_level",
    "junction_result",
    "approach_result",
    "both_high",
    "both_low",
}


class DensityMessageTest(unittest.TestCase):

    def setUp(self):
        self.config = load_config()

        self.metric = {
            "schema_version": 2,
            "metric_id": "a" * 64,
            "run_id": "5a191c4d-3e6f-4171-9768-c375f174621a",
            "scenario_id": "S1",
            "seed": 42,
            "junction_id": "K1",
            "window_id": 1,
            "window_end_s": 30,
            "window_complete": True,
            "plan_id": "fixed_offset45",
            "control_mode": "fixed",
            "source_produced_at_utc": "2026-12-22T09:24:30.000Z",
            "metrics_generated_at_utc": "2026-12-22T09:24:32.257Z",
            "avg_queue_extent_m": 0.0,
            "avg_occupancy_pct": 0.0,
            "avg_halting_count": 0.0,
            "approach_avg_queue_m": 0.0,
            "approach_avg_occupancy_pct": 0.0,
            "approach_avg_halting_count": 0.0,
        }

    def build(self, metric=None):
        if metric is None:
            metric = self.metric

        density = classify_traffic_density(
            metric, self.config
        )

        return build_density_message(metric, density)

    def test_exact_17_fields(self):
        message = self.build()

        self.assertEqual(len(message), 17)
        self.assertEqual(set(message), EXPECTED_FIELDS)

    def test_fixed_mode(self):
        message = self.build()

        self.assertTrue(message["valid"])
        self.assertTrue(message["both_low"])

    def test_adaptive_mode(self):
        self.metric["control_mode"] = "adaptive"

        message = self.build()

        self.assertTrue(message["valid"])
        self.assertTrue(message["both_low"])

    def test_both_high(self):
        self.metric.update({
            "avg_queue_extent_m": 50.0,
            "avg_occupancy_pct": 30.0,
            "avg_halting_count": 10.0,
            "approach_avg_queue_m": 50.0,
            "approach_avg_occupancy_pct": 30.0,
            "approach_avg_halting_count": 10.0,
        })

        message = self.build()

        self.assertTrue(message["both_high"])
        self.assertFalse(message["both_low"])

    def test_both_low(self):
        message = self.build()

        self.assertFalse(message["both_high"])
        self.assertTrue(message["both_low"])

    def test_mixed_density(self):
        self.metric.update({
            "avg_queue_extent_m": 50.0,
            "avg_occupancy_pct": 30.0,
            "avg_halting_count": 10.0,
        })

        message = self.build()

        self.assertEqual(
            message["junction_density_level"], "high"
        )
        self.assertEqual(
            message["approach_density_level"], "low"
        )
        self.assertFalse(message["both_high"])
        self.assertFalse(message["both_low"])

    def test_all_three_junctions(self):
        for junction_id in ("K1", "K2", "K3"):
            with self.subTest(junction=junction_id):
                metric = deepcopy(self.metric)
                metric["junction_id"] = junction_id

                message = self.build(metric)

                self.assertTrue(message["valid"])
                self.assertEqual(
                    message["junction_id"], junction_id
                )

    def test_k3_provisional_status(self):
        self.metric["junction_id"] = "K3"

        message = self.build()

        self.assertTrue(message["valid"])
        self.assertEqual(
            message["junction_result"]["calibration_status"],
            "provisional",
        )

    def test_preserve_utc_timestamps(self):
        message = self.build()

        for field in (
            "source_produced_at_utc",
            "metrics_generated_at_utc",
        ):
            self.assertEqual(
                message[field], self.metric[field]
            )

    def test_preserve_null_source_timestamp(self):
        self.metric["source_produced_at_utc"] = None

        message = self.build()

        self.assertIsNone(
            message["source_produced_at_utc"]
        )

    def test_preserve_metric_id(self):
        message = self.build()

        self.assertEqual(
            message["metric_id"],
            self.metric["metric_id"],
        )

    def test_invalid_density(self):
        self.metric["window_complete"] = False

        message = self.build()

        self.assertFalse(message["valid"])
        self.assertFalse(message["both_high"])
        self.assertFalse(message["both_low"])

    def test_missing_required_field(self):
        del self.metric["metric_id"]

        self.assertIsNone(self.build())

    def test_invalid_run_id(self):
        self.metric["run_id"] = "invalid"

        self.assertIsNone(self.build())

    def test_unknown_junction(self):
        self.metric["junction_id"] = "K99"

        self.assertIsNone(self.build())

    def test_invalid_window_id(self):
        self.metric["window_id"] = 0

        self.assertIsNone(self.build())

    def test_input_not_modified(self):
        original = deepcopy(self.metric)

        self.build()

        self.assertEqual(self.metric, original)


if __name__ == "__main__":
    unittest.main()
