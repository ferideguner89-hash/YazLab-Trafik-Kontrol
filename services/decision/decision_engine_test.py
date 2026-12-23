import unittest
from copy import deepcopy
from uuid import uuid4

from .density import load_config
from .decision_engine import DecisionEngine, utc_now


class DecisionEngineTest(unittest.TestCase):

    def setUp(self):
        self.config = deepcopy(load_config())
        self.run_id = str(uuid4())

        self.config["control"]["enabled"] = True
        self.config["control"]["active_run_id"] = self.run_id

        self.engine = DecisionEngine(self.config)

        self.default_plan = "fixed_offset45"
        self.alternative_plan = "k1_ana_yol_aday10"

    def metric(
        self,
        window_id,
        junction="K1",
        junction_level="high",
        approach_level="high",
        plan=None,
        **overrides,
    ):
        window_size = self.config["metrics"]["window_size_s"]

        metric = {
            "schema_version": 2,
            "metric_id": str(uuid4()),
            "run_id": self.run_id,
            "scenario_id": "S2",
            "seed": 42,
            "control_mode": "adaptive",
            "junction_id": junction,
            "window_id": window_id,
            "window_start_s": (window_id - 1) * window_size,
            "window_end_s": window_id * window_size,
            "last_simulation_time": window_id * window_size,
            "window_complete": True,
            "plan_changed": False,
            "plan_id": plan or self.default_plan,
            "source_produced_at_utc": utc_now(),
        }

        sections = (
            ("junction_density", junction_level),
            ("density", approach_level),
        )

        for section, level in sections:
            thresholds = self.config[section][
                "junctions"
            ][junction]["thresholds"]

            for field, limits in thresholds.items():
                if level == "high":
                    metric[field] = limits["high"]
                elif level == "medium":
                    metric[field] = limits["medium"]
                else:
                    metric[field] = 0.0

        metric.update(overrides)

        return metric

    def process(self, window_id, **kwargs):
        return self.engine.process_metric(
            self.metric(window_id, **kwargs)
        )

    def create_command(self):
        self.assertIsNone(self.process(1)["command"])
        self.assertIsNone(self.process(2)["command"])

        result = self.process(3)

        self.assertEqual(
            result["reason"],
            "command_created",
        )

        self.assertIsNotNone(result["command"])

        return result["command"]

    def state(self, junction="K1"):
        return self.engine.get_state(
            self.run_id,
            junction,
        )

    def event(self, command, status="applied", **overrides):
        timestamp = utc_now()
        applied = status == "applied"

        event = {
            key: command[key]
            for key in (
                "command_id",
                "run_id",
                "scenario_id",
                "seed",
                "junction_id",
                "command_seq",
                "target_plan_id",
                "source_simulation_time",
                "source_produced_at_utc",
                "decision_at_utc",
            )
        }

        event.update({
            "schema_version": 1,
            "event_id": str(uuid4()),
            "status": status,
            "previous_plan_id": self.default_plan,
            "active_plan_id": (
                command["target_plan_id"]
                if applied else self.default_plan
            ),
            "received_simulation_time": 95,
            "applied_simulation_time": 100 if applied else None,
            "received_at_utc": timestamp,
            "applied_at_utc": timestamp if applied else None,
            "event_at_utc": timestamp,
            "changed_tls_ids": ["test_tls"] if applied else [],
            "reason": "unit_test",
        })

        event.update(overrides)

        return event

    def test_three_high_windows_create_command(self):
        command = self.create_command()

        self.assertEqual(
            command["target_plan_id"],
            self.alternative_plan,
        )

        self.assertEqual(command["command_seq"], 1)
        self.assertEqual(command["source_simulation_time"], 90)
        self.assertEqual(command["valid_until_simulation_time"], 210)

    def test_active_plan_unchanged_until_applied(self):
        self.create_command()

        self.assertEqual(
            self.state().active_plan_id,
            self.default_plan,
        )

    def test_duplicate_window_not_counted(self):
        self.process(1)

        result = self.process(1)

        self.assertEqual(
            result["reason"],
            "duplicate_or_old_window",
        )

        self.assertEqual(self.state().consecutive_high, 1)

    def test_old_window_not_counted(self):
        self.process(1)
        self.process(2)

        result = self.process(1)

        self.assertEqual(
            result["reason"],
            "duplicate_or_old_window",
        )

        self.assertEqual(self.state().consecutive_high, 2)

    def test_missing_window_resets_streak(self):
        self.process(1)
        self.process(2)

        result = self.process(4)

        self.assertIsNone(result["command"])
        self.assertEqual(self.state().consecutive_high, 1)

    def test_incomplete_window_resets_streak(self):
        self.process(1)
        self.process(2)

        result = self.process(3, window_complete=False)

        self.assertEqual(result["reason"], "invalid_density")
        self.assertEqual(self.state().consecutive_high, 0)

    def test_only_junction_high_does_not_trigger(self):
        for window in range(1, 5):
            result = self.process(
                window,
                approach_level="medium",
            )

            self.assertIsNone(result["command"])

        self.assertEqual(self.state().consecutive_high, 0)

    def test_only_approach_high_does_not_trigger(self):
        for window in range(1, 5):
            result = self.process(
                window,
                junction_level="medium",
            )

            self.assertIsNone(result["command"])

    def test_medium_resets_streak(self):
        self.process(1)
        self.process(2)

        self.process(
            3,
            junction_level="medium",
            approach_level="medium",
        )

        self.assertEqual(self.state().consecutive_high, 0)
        self.assertIsNone(self.process(4)["command"])

    def test_fixed_mode_cannot_create_command(self):
        result = self.process(1, control_mode="fixed")

        self.assertEqual(
            result["reason"],
            "control_mode_not_allowed",
        )

    def test_disabled_control(self):
        self.config["control"]["enabled"] = False

        result = self.process(1)

        self.assertEqual(result["reason"], "control_disabled")

    def test_inactive_run(self):
        result = self.process(1, run_id=str(uuid4()))

        self.assertEqual(result["reason"], "inactive_run")

    def test_k3_three_high_windows_create_command(self):
        self.config["control"]["junctions"]["K3"]["enabled"] = True
        self.engine = DecisionEngine(self.config)

        self.assertIsNone(self.process(1, junction="K3")["command"])
        self.assertIsNone(self.process(2, junction="K3")["command"])

        result = self.process(3, junction="K3")
        self.assertEqual(result["reason"], "command_created")
        self.assertIsNotNone(result["command"])
        self.assertEqual(result["command"]["junction_id"], "K3")
        self.assertEqual(
            result["command"]["target_plan_id"],
            "k3_yan_yol_aday10",
        )

    def test_k3_non_consecutive_high_windows(self):
        self.config["control"]["junctions"]["K3"]["enabled"] = True
        self.engine = DecisionEngine(self.config)

        levels = ("high", "high", "low", "high", "high")

        for window, level in enumerate(levels, 1):
            result = self.process(
                window,
                junction="K3",
                junction_level=level,
                approach_level=level,
            )
            self.assertIsNone(result["command"])

    def test_k3_fixed_mode_no_command(self):
        self.config["control"]["junctions"]["K3"]["enabled"] = True
        self.engine = DecisionEngine(self.config)

        for window in range(1, 5):
            result = self.process(
                window,
                junction="K3",
                control_mode="fixed",
            )
            self.assertIsNone(result["command"])

    def test_k3_control_disabled(self):
        self.config["control"]["junctions"]["K3"]["enabled"] = False
        self.engine = DecisionEngine(self.config)
        for window in range(1, 5):
            result = self.process(window, junction="K3")

            self.assertEqual(
                result["reason"],
                "junction_control_disabled",
            )

            self.assertTrue(result["density"]["valid"])
            self.assertIsNone(result["command"])

    def test_k2_alternative_plan(self):
        self.process(1, junction="K2")
        self.process(2, junction="K2")

        result = self.process(3, junction="K2")

        self.assertEqual(
            result["command"]["target_plan_id"],
            "k2_yan_yol_aday10",
        )

    def test_junction_states_are_independent(self):
        self.process(1, junction="K1")
        self.process(2, junction="K1")
        self.process(1, junction="K2")

        self.assertEqual(self.state("K1").consecutive_high, 2)
        self.assertEqual(self.state("K2").consecutive_high, 1)

    def test_pending_command_blocks_new_command(self):
        command = self.create_command()

        result = self.process(4)

        self.assertEqual(result["reason"], "command_pending")
        self.assertEqual(self.state().pending_command, command)

    def test_accepted_does_not_change_plan(self):
        command = self.create_command()

        result = self.engine.process_event(
            self.event(command, status="accepted")
        )

        self.assertEqual(result["reason"], "command_accepted")
        self.assertEqual(
            self.state().active_plan_id,
            self.default_plan,
        )

        self.assertIsNotNone(self.state().pending_command)

    def test_applied_updates_active_plan(self):
        command = self.create_command()

        result = self.engine.process_event(
            self.event(command)
        )

        self.assertEqual(result["reason"], "plan_applied")
        self.assertEqual(
            self.state().active_plan_id,
            self.alternative_plan,
        )

        self.assertEqual(
            self.state().last_switch_simulation_time,
            100,
        )

        self.assertIsNone(self.state().pending_command)

    def test_wrong_command_event_ignored(self):
        command = self.create_command()

        result = self.engine.process_event(
            self.event(command, command_id=str(uuid4()))
        )

        self.assertEqual(
            result["reason"],
            "event_mismatch:command_id",
        )

        self.assertIsNotNone(self.state().pending_command)

    def test_duplicate_terminal_event_ignored(self):
        command = self.create_command()
        event = self.event(command)

        self.engine.process_event(event)

        result = self.engine.process_event(event)

        self.assertEqual(result["reason"], "no_pending_command")

    def test_rejected_command_clears_pending(self):
        command = self.create_command()

        result = self.engine.process_event(
            self.event(command, status="rejected")
        )

        self.assertEqual(result["reason"], "command_rejected")
        self.assertIsNone(self.state().pending_command)

    def test_expired_command_clears_pending(self):
        command = self.create_command()

        result = self.engine.process_event(
            self.event(
                command,
                status="expired",
                received_simulation_time=215,
            )
        )

        self.assertEqual(result["reason"], "command_expired")
        self.assertIsNone(self.state().pending_command)

    def test_partial_failure_blocks_control(self):
        command = self.create_command()

        result = self.engine.process_event(
            self.event(
                command,
                status="failed",
                active_plan_id=None,
                changed_tls_ids=["test_tls"],
            )
        )

        self.assertEqual(
            result["reason"],
            "partial_application_failed",
        )

        self.assertIsNone(self.state().active_plan_id)

        result = self.process(4)

        self.assertEqual(result["reason"], "active_plan_unknown")

    def test_minimum_switch_interval(self):
        command = self.create_command()

        self.engine.process_event(self.event(command))

        for window in range(4, 10):
            result = self.process(
                window,
                junction_level="low",
                approach_level="low",
                plan=self.alternative_plan,
            )

            self.assertIsNone(result["command"])

        self.assertEqual(
            result["reason"],
            "minimum_switch_interval",
        )

    def test_three_low_windows_return_to_default(self):
        command = self.create_command()

        self.engine.process_event(self.event(command))

        for window in range(4, 10):
            self.process(
                window,
                junction_level="low",
                approach_level="low",
                plan=self.alternative_plan,
            )

        result = self.process(
            10,
            junction_level="low",
            approach_level="low",
            plan=self.alternative_plan,
        )

        self.assertIsNotNone(result["command"])

        self.assertEqual(
            result["command"]["target_plan_id"],
            self.default_plan,
        )

        self.assertEqual(result["command"]["command_seq"], 2)

    def test_missing_source_utc_blocks_command(self):
        self.process(1)
        self.process(2)

        result = self.process(
            3,
            source_produced_at_utc=None,
        )

        self.assertEqual(result["reason"], "invalid_source_utc")
        self.assertIsNone(result["command"])

    def test_future_source_utc_blocks_command(self):
        self.process(1)
        self.process(2)

        result = self.process(
            3,
            source_produced_at_utc="2099-01-01T00:00:00Z",
        )

        self.assertEqual(
            result["reason"],
            "invalid_source_clock_order",
        )

    def test_invalid_run_uuid(self):
        result = self.process(1, run_id="invalid")

        self.assertEqual(result["reason"], "invalid_run_id")

    def test_invalid_metric_object(self):
        result = self.engine.process_metric([])

        self.assertEqual(result["reason"], "invalid_metric")

    def test_mixed_plan_window_resets_streak(self):
        self.process(1)
        self.process(2)

        result = self.process(3, plan_changed=True)

        self.assertEqual(result["reason"], "mixed_plan_window")
        self.assertEqual(self.state().consecutive_high, 0)

    def test_invalid_window_alignment(self):
        result = self.process(1, window_end_s=31)

        self.assertEqual(
            result["reason"],
            "invalid_window_alignment",
        )

    def test_invalid_application_time(self):
        command = self.create_command()

        result = self.engine.process_event(
            self.event(
                command,
                applied_simulation_time=211,
            )
        )

        self.assertEqual(
            result["reason"],
            "invalid_application_time",
        )

        self.assertIsNotNone(self.state().pending_command)


if __name__ == "__main__":
    unittest.main(verbosity=2)
