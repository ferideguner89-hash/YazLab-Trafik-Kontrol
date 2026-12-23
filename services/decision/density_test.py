import unittest

from services.decision.density import (
    load_config,
    classify_density,
    classify_indicator,
    classify_approach_density,
    classify_junction_density,
    classify_traffic_density,
)

from services.decision.density import (
    load_config,
    classify_density,
    classify_indicator,
)


class DensityClassificationTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.config = load_config()

    def make_metric(
        self,
        junction_id="K1",
        queue=0.0,
        occupancy=0.0,
        halting=0.0,
        **overrides,
    ):
        metric = {
            "schema_version": 2,
            "junction_id": junction_id,
            "window_complete": True,
            "approach_avg_queue_m": queue,
            "approach_avg_occupancy_pct": occupancy,
            "approach_avg_halting_count": halting,
        }

        metric.update(overrides)

        return metric

    def assert_density(self, metric, expected):
        result = classify_density(metric, self.config)

        self.assertTrue(result["valid"])
        self.assertEqual(
            result["density_level"],
            expected,
        )

    def assert_invalid(self, metric, expected_reason):
        result = classify_density(metric, self.config)

        self.assertFalse(result["valid"])
        self.assertIsNone(result["density_level"])
        self.assertEqual(
            result["reason"],
            expected_reason,
        )

    # K1 yogunluk seviyeleri

    def test_k1_low(self):
        metric = self.make_metric(
            "K1", 3.0, 2.0, 0.5
        )
        self.assert_density(metric, "low")

    def test_k1_medium(self):
        metric = self.make_metric(
            "K1", 10.0, 8.0, 2.5
        )
        self.assert_density(metric, "medium")

    def test_k1_high(self):
        metric = self.make_metric(
            "K1", 35.0, 18.0, 3.0
        )
        self.assert_density(metric, "high")

    # K2 yogunluk seviyeleri

    def test_k2_low(self):
        metric = self.make_metric(
            "K2", 2.0, 3.0, 0.5
        )
        self.assert_density(metric, "low")

    def test_k2_medium(self):
        metric = self.make_metric(
            "K2", 8.0, 10.0, 2.0
        )
        self.assert_density(metric, "medium")

    def test_k2_high(self):
        metric = self.make_metric(
            "K2", 30.0, 50.0, 8.0
        )
        self.assert_density(metric, "high")

    # K3 yogunluk seviyeleri

    def test_k3_low(self):
        metric = self.make_metric(
            "K3", 3.0, 5.0, 0.5
        )
        self.assert_density(metric, "low")

    def test_k3_medium(self):
        metric = self.make_metric(
            "K3", 10.0, 15.0, 2.5
        )
        self.assert_density(metric, "medium")

    def test_k3_high(self):
        metric = self.make_metric(
            "K3", 20.0, 30.0, 5.0
        )
        self.assert_density(metric, "high")

    def test_k3_calibration_status(self):
        metric = self.make_metric(
            "K3", 20.0, 30.0, 5.0
        )

        result = classify_density(
            metric,
            self.config,
        )

        self.assertEqual(
            result["calibration_status"],
            "provisional",
        )

    # Karar kurali testleri

    def test_empty_junction(self):
        metric = self.make_metric()
        self.assert_density(metric, "low")

    def test_single_high_indicator(self):
        metric = self.make_metric(
            "K1", 50.0, 1.0, 0.0
        )
        self.assert_density(metric, "low")

    def test_high_and_medium_indicators(self):
        metric = self.make_metric(
            "K1", 35.0, 8.0, 0.0
        )
        self.assert_density(metric, "medium")

    def test_two_high_indicators(self):
        metric = self.make_metric(
            "K1", 35.0, 18.0, 0.0
        )
        self.assert_density(metric, "high")

    def test_two_medium_indicators(self):
        metric = self.make_metric(
            "K1", 10.0, 8.0, 0.0
        )
        self.assert_density(metric, "medium")

    # Esik siniri testleri

    def test_medium_boundary(self):
        metric = self.make_metric(
            "K1", 8.0, 6.0, 2.0
        )
        self.assert_density(metric, "medium")

    def test_high_boundary(self):
        metric = self.make_metric(
            "K1", 25.0, 15.0, 5.0
        )
        self.assert_density(metric, "high")

    def test_below_medium_boundary(self):
        metric = self.make_metric(
            "K1", 7.99, 5.99, 1.99
        )
        self.assert_density(metric, "low")

    def test_below_high_boundary(self):
        metric = self.make_metric(
            "K1", 24.99, 14.99, 4.99
        )
        self.assert_density(metric, "medium")

    def test_all_configured_indicator_boundaries(self):
        junctions = self.config["density"]["junctions"]

        for junction_id, junction_config in junctions.items():
            for name, thresholds in (
                junction_config["thresholds"].items()
            ):
                with self.subTest(
                    junction=junction_id,
                    indicator=name,
                ):
                    self.assertEqual(
                        classify_indicator(
                            thresholds["medium"],
                            thresholds,
                        ),
                        "medium",
                    )

                    self.assertEqual(
                        classify_indicator(
                            thresholds["high"],
                            thresholds,
                        ),
                        "high",
                    )

    # Gecersiz veri testleri

    def test_old_schema_version(self):
        metric = self.make_metric(
            schema_version=1
        )

        self.assert_invalid(
            metric,
            "unsupported_schema_version",
        )

    def test_missing_schema_version(self):
        metric = self.make_metric()
        del metric["schema_version"]

        self.assert_invalid(
            metric,
            "unsupported_schema_version",
        )

    def test_incomplete_window(self):
        metric = self.make_metric(
            window_complete=False
        )

        self.assert_invalid(
            metric,
            "incomplete_window",
        )

    def test_missing_window_complete(self):
        metric = self.make_metric()
        del metric["window_complete"]

        self.assert_invalid(
            metric,
            "incomplete_window",
        )

    def test_unknown_junction(self):
        metric = self.make_metric("K99")

        self.assert_invalid(
            metric,
            "unknown_junction",
        )

    def test_missing_indicator(self):
        metric = self.make_metric()
        del metric["approach_avg_queue_m"]

        self.assert_invalid(
            metric,
            "invalid_indicator:approach_avg_queue_m",
        )

    def test_null_indicator(self):
        metric = self.make_metric(queue=None)

        self.assert_invalid(
            metric,
            "invalid_indicator:approach_avg_queue_m",
        )

    def test_negative_indicator(self):
        metric = self.make_metric(queue=-1.0)

        self.assert_invalid(
            metric,
            "invalid_indicator:approach_avg_queue_m",
        )

    def test_nan_indicator(self):
        metric = self.make_metric(
            queue=float("nan")
        )

        self.assert_invalid(
            metric,
            "invalid_indicator:approach_avg_queue_m",
        )

    def test_infinite_indicator(self):
        metric = self.make_metric(
            queue=float("inf")
        )

        self.assert_invalid(
            metric,
            "invalid_indicator:approach_avg_queue_m",
        )

    def test_string_indicator(self):
        metric = self.make_metric(queue="35")

        self.assert_invalid(
            metric,
            "invalid_indicator:approach_avg_queue_m",
        )

    def test_boolean_indicator(self):
        metric = self.make_metric(queue=True)

        self.assert_invalid(
            metric,
            "invalid_indicator:approach_avg_queue_m",
        )

    def test_invalid_occupancy(self):
        metric = self.make_metric(
            occupancy=101.0
        )

        self.assert_invalid(
            metric,
            "invalid_indicator:approach_avg_occupancy_pct",
        )
class JunctionDensityTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.config = load_config()

    def make_metric(
        self,
        junction_id="K1",
        queue=0.0,
        occupancy=0.0,
        halting=0.0,
        **overrides,
    ):
        metric = {
            "schema_version": 2,
            "junction_id": junction_id,
            "window_complete": True,
            "avg_queue_extent_m": queue,
            "avg_occupancy_pct": occupancy,
            "avg_halting_count": halting,
            "approach_avg_queue_m": 0.0,
            "approach_avg_occupancy_pct": 0.0,
            "approach_avg_halting_count": 0.0,
        }

        metric.update(overrides)
        return metric

    def assert_density(self, metric, expected):
        result = classify_junction_density(
            metric,
            self.config,
        )

        self.assertTrue(result["valid"])
        self.assertEqual(
            result["density_level"],
            expected,
        )

    def assert_invalid(self, metric, expected_reason):
        result = classify_junction_density(
            metric,
            self.config,
        )

        self.assertFalse(result["valid"])
        self.assertIsNone(result["density_level"])
        self.assertEqual(
            result["reason"],
            expected_reason,
        )

    # K1 yogunluk testleri

    def test_k1_low(self):
        self.assert_density(
            self.make_metric("K1", 5.0, 1.0, 0.5),
            "low",
        )

    def test_k1_medium(self):
        self.assert_density(
            self.make_metric("K1", 20.0, 5.0, 3.0),
            "medium",
        )

    def test_k1_high(self):
        self.assert_density(
            self.make_metric("K1", 50.0, 12.0, 10.0),
            "high",
        )

    # K2 yogunluk testleri

    def test_k2_low(self):
        self.assert_density(
            self.make_metric("K2", 3.0, 1.0, 0.5),
            "low",
        )

    def test_k2_medium(self):
        self.assert_density(
            self.make_metric("K2", 10.0, 5.0, 2.0),
            "medium",
        )

    def test_k2_high(self):
        self.assert_density(
            self.make_metric("K2", 30.0, 15.0, 8.0),
            "high",
        )

    # K3 yogunluk testleri

    def test_k3_low(self):
        self.assert_density(
            self.make_metric("K3", 3.0, 1.0, 0.5),
            "low",
        )

    def test_k3_medium(self):
        self.assert_density(
            self.make_metric("K3", 10.0, 5.0, 2.0),
            "medium",
        )

    def test_k3_high(self):
        self.assert_density(
            self.make_metric("K3", 20.0, 10.0, 3.0),
            "high",
        )

    # Esik ve karar kurali testleri

    def test_empty_junction(self):
        self.assert_density(
            self.make_metric(),
            "low",
        )

    def test_medium_boundary(self):
        self.assert_density(
            self.make_metric("K1", 10.0, 3.0, 2.0),
            "medium",
        )

    def test_high_boundary(self):
        self.assert_density(
            self.make_metric("K1", 30.0, 8.0, 6.0),
            "high",
        )

    def test_single_high_indicator(self):
        self.assert_density(
            self.make_metric("K1", 50.0, 1.0, 0.0),
            "low",
        )

    def test_two_high_indicators(self):
        self.assert_density(
            self.make_metric("K1", 50.0, 10.0, 0.0),
            "high",
        )

    def test_high_and_medium_indicators(self):
        self.assert_density(
            self.make_metric("K1", 50.0, 5.0, 0.0),
            "medium",
        )

    def test_all_configured_boundaries(self):
        junctions = self.config[
            "junction_density"
        ]["junctions"]

        for junction_id, junction_config in junctions.items():
            for name, thresholds in (
                junction_config["thresholds"].items()
            ):
                with self.subTest(
                    junction=junction_id,
                    indicator=name,
                ):
                    self.assertEqual(
                        classify_indicator(
                            thresholds["medium"],
                            thresholds,
                        ),
                        "medium",
                    )

                    self.assertEqual(
                        classify_indicator(
                            thresholds["high"],
                            thresholds,
                        ),
                        "high",
                    )

    # Gecersiz veri testleri

    def test_incomplete_window(self):
        self.assert_invalid(
            self.make_metric(window_complete=False),
            "incomplete_window",
        )

    def test_unsupported_schema(self):
        self.assert_invalid(
            self.make_metric(schema_version=1),
            "unsupported_schema_version",
        )

    def test_unknown_junction(self):
        self.assert_invalid(
            self.make_metric("K99"),
            "unknown_junction",
        )

    def test_missing_indicator(self):
        metric = self.make_metric()
        del metric["avg_queue_extent_m"]

        self.assert_invalid(
            metric,
            "invalid_indicator:avg_queue_extent_m",
        )

    def test_null_indicator(self):
        self.assert_invalid(
            self.make_metric(queue=None),
            "invalid_indicator:avg_queue_extent_m",
        )

    def test_negative_indicator(self):
        self.assert_invalid(
            self.make_metric(queue=-1.0),
            "invalid_indicator:avg_queue_extent_m",
        )

    def test_nan_indicator(self):
        self.assert_invalid(
            self.make_metric(queue=float("nan")),
            "invalid_indicator:avg_queue_extent_m",
        )

    def test_infinite_indicator(self):
        self.assert_invalid(
            self.make_metric(queue=float("inf")),
            "invalid_indicator:avg_queue_extent_m",
        )

    def test_boolean_indicator(self):
        self.assert_invalid(
            self.make_metric(queue=True),
            "invalid_indicator:avg_queue_extent_m",
        )

    def test_invalid_occupancy(self):
        self.assert_invalid(
            self.make_metric(occupancy=101.0),
            "invalid_indicator:avg_occupancy_pct",
        )

    # Cift siniflandirma testleri

    def test_junction_medium_approach_low(self):
        metric = self.make_metric(
            "K1", 20.0, 5.0, 3.0
        )

        result = classify_traffic_density(
            metric,
            self.config,
        )

        self.assertTrue(result["valid"])
        self.assertEqual(
            result["junction_density_level"],
            "medium",
        )
        self.assertEqual(
            result["approach_density_level"],
            "low",
        )

    def test_both_high(self):
        metric = self.make_metric(
            "K1", 50.0, 12.0, 10.0,
            approach_avg_queue_m=45.0,
            approach_avg_occupancy_pct=20.0,
            approach_avg_halting_count=8.0,
        )

        result = classify_traffic_density(
            metric,
            self.config,
        )

        self.assertTrue(result["valid"])
        self.assertEqual(
            result["junction_density_level"],
            "high",
        )
        self.assertEqual(
            result["approach_density_level"],
            "high",
        )

    def test_invalid_approach(self):
        metric = self.make_metric(
            approach_avg_queue_m=None,
        )

        result = classify_traffic_density(
            metric,
            self.config,
        )

        self.assertFalse(result["valid"])
        self.assertTrue(
            result["junction_result"]["valid"]
        )
        self.assertFalse(
            result["approach_result"]["valid"]
        )

    def test_invalid_junction(self):
        metric = self.make_metric(queue=None)

        result = classify_traffic_density(
            metric,
            self.config,
        )

        self.assertFalse(result["valid"])
        self.assertFalse(
            result["junction_result"]["valid"]
        )
        self.assertTrue(
            result["approach_result"]["valid"]
        )

    def test_backward_compatibility(self):
        metric = self.make_metric()

        self.assertEqual(
            classify_density(metric, self.config),
            classify_approach_density(
                metric,
                self.config,
            ),
        )

if __name__ == "__main__":
    unittest.main(verbosity=2)