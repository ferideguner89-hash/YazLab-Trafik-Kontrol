import re
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Optional
from uuid import UUID, uuid4

from .density import classify_traffic_density


def utc_now():
    return (
        datetime.now(timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


def valid_utc(value):
    if not isinstance(value, str):
        return False

    if not re.fullmatch(
        r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?Z",
        value,
    ):
        return False

    try:
        datetime.fromisoformat(value.replace("Z", "+00:00"))
        return True
    except ValueError:
        return False


def canonical_uuid(value):
    if not isinstance(value, str):
        return False

    try:
        return str(UUID(value)) == value
    except (ValueError, TypeError, AttributeError):
        return False


@dataclass
class JunctionState:
    active_plan_id: Optional[str]
    last_window_id: Optional[int] = None
    last_window_end_s: Optional[int] = None
    last_switch_simulation_time: Optional[int] = None
    consecutive_high: int = 0
    consecutive_low: int = 0
    command_seq: int = 0
    pending_command: Optional[dict] = None

    def reset_streaks(self):
        self.consecutive_high = 0
        self.consecutive_low = 0


class DecisionEngine:

    def __init__(self, config):
        self.config = config
        self.control = config["control"]
        self.metrics_config = config["metrics"]
        self.states = {}

    def get_state(self, run_id, junction_id):
        key = (run_id, junction_id)

        if key not in self.states:
            self.states[key] = JunctionState(
                active_plan_id=self.control["default_plan_id"]
            )

        return self.states[key]

    def result(self, reason, density=None, command=None):
        return {
            "reason": reason,
            "density": density,
            "command": command,
        }

    def process_metric(self, metric):
        if not isinstance(metric, dict):
            return self.result("invalid_metric")

        if not isinstance(metric.get("junction_id"), str):
            return self.result("invalid_junction_id")

        density = classify_traffic_density(
            metric,
            self.config,
        )

        run_id = metric.get("run_id")
        junction_id = metric.get("junction_id")

        if not canonical_uuid(run_id):
            return self.result("invalid_run_id", density)

        if junction_id not in self.control["junctions"]:
            return self.result("unknown_junction", density)

        if not self.control["enabled"]:
            return self.result("control_disabled", density)

        if metric.get("control_mode") != self.control[
            "allowed_control_mode"
        ]:
            return self.result("control_mode_not_allowed", density)

        if run_id != self.control["active_run_id"]:
            return self.result("inactive_run", density)

        junction_config = self.control["junctions"][junction_id]

        if not junction_config["enabled"]:
            return self.result("junction_control_disabled", density)

        state = self.get_state(run_id, junction_id)

        window_id = metric.get("window_id")
        window_end = metric.get("window_end_s")
        window_start = metric.get("window_start_s")
        simulation_time = metric.get("last_simulation_time")
        window_size = self.metrics_config["window_size_s"]

        if any(
            type(value) is not int
            for value in (
                window_id,
                window_end,
                window_start,
                simulation_time,
            )
        ):
            state.reset_streaks()
            return self.result("invalid_window_metadata", density)

        if (
            window_id <= 0
            or window_start < 0
            or window_end - window_start != window_size
            or window_end != window_id * window_size
            or simulation_time != window_end
        ):
            state.reset_streaks()
            return self.result("invalid_window_alignment", density)

        if (
            state.last_window_id is not None
            and window_id <= state.last_window_id
        ):
            return self.result(
                "duplicate_or_old_window",
                density,
            )

        if state.last_window_id is not None:
            if (
                window_id != state.last_window_id + 1
                or window_start != state.last_window_end_s
            ):
                state.reset_streaks()

        state.last_window_id = window_id
        state.last_window_end_s = window_end

        if not density["valid"]:
            state.reset_streaks()
            return self.result("invalid_density", density)

        if state.pending_command is not None:
            state.reset_streaks()
            return self.result("command_pending", density)

        if state.active_plan_id is None:
            state.reset_streaks()
            return self.result("active_plan_unknown", density)

        if metric.get("plan_changed") is not False:
            state.reset_streaks()
            return self.result("mixed_plan_window", density)

        if metric.get("plan_id") != state.active_plan_id:
            state.reset_streaks()
            return self.result("active_plan_mismatch", density)

        junction_level = density["junction_density_level"]
        approach_level = density["approach_density_level"]

        both_high = (
            junction_level == "high"
            and approach_level == "high"
        )

        both_low = (
            junction_level == "low"
            and approach_level == "low"
        )

        if both_high:
            state.consecutive_high += 1
            state.consecutive_low = 0

        elif both_low:
            state.consecutive_low += 1
            state.consecutive_high = 0

        else:
            state.reset_streaks()

        default_plan = self.control["default_plan_id"]
        alternative_plan = junction_config["alternative_plan_id"]

        target_plan = None
        reason = None

        if (
            state.active_plan_id == default_plan
            and state.consecutive_high
            >= self.control["consecutive_high_windows"]
        ):
            target_plan = alternative_plan
            reason = "sustained_high_main_road"

        elif (
            state.active_plan_id == alternative_plan
            and state.consecutive_low
            >= self.control["consecutive_low_windows"]
        ):
            target_plan = default_plan
            reason = "sustained_low_traffic"

        if target_plan is None:
            return self.result("no_plan_change", density)

        if state.last_switch_simulation_time is not None:
            elapsed = (
                simulation_time
                - state.last_switch_simulation_time
            )

            if elapsed < self.control[
                "minimum_switch_interval_s"
            ]:
                return self.result(
                    "minimum_switch_interval",
                    density,
                )

        source_utc = metric.get("source_produced_at_utc")

        if not valid_utc(source_utc):
            return self.result("invalid_source_utc", density)

        scenario_id = metric.get("scenario_id")
        seed = metric.get("seed")

        if (
            not isinstance(scenario_id, str)
            or not scenario_id
            or type(seed) is not int
        ):
            return self.result("invalid_run_metadata", density)

        decision_utc = utc_now()

        source_dt = datetime.fromisoformat(
            source_utc.replace("Z", "+00:00")
        )

        decision_dt = datetime.fromisoformat(
            decision_utc.replace("Z", "+00:00")
        )

        if source_dt > decision_dt:
            return self.result("invalid_source_clock_order", density)

        state.command_seq += 1

        command = {
            "schema_version": self.control[
                "command_schema_version"
            ],
            "command_id": str(uuid4()),
            "run_id": run_id,
            "scenario_id": scenario_id,
            "seed": seed,
            "junction_id": junction_id,
            "target_plan_id": target_plan,
            "command_seq": state.command_seq,
            "source_simulation_time": simulation_time,
            "source_produced_at_utc": source_utc,
            "decision_at_utc": decision_utc,
            "reason": reason,
            "valid_until_simulation_time": (
                simulation_time
                + self.control["command_validity_s"]
            ),
        }

        state.pending_command = command
        state.reset_streaks()

        return self.result(
            "command_created",
            density,
            command,
        )

    def process_event(self, event):
        if not isinstance(event, dict):
            return self.result("invalid_event")

        if type(event.get("schema_version")) is not int:
            return self.result("invalid_event_schema")

        if event["schema_version"] != self.control[
            "command_schema_version"
        ]:
            return self.result("unsupported_event_schema")

        run_id = event.get("run_id")
        junction_id = event.get("junction_id")

        if not canonical_uuid(run_id):
            return self.result("invalid_event_run")

        if not canonical_uuid(event.get("event_id")):
            return self.result("invalid_event_id")

        if not isinstance(junction_id, str):
            return self.result("invalid_event_junction")

        if run_id != self.control["active_run_id"]:
            return self.result("inactive_event_run")

        state = self.states.get((run_id, junction_id))

        if state is None:
            return self.result("unknown_event_state")

        pending = state.pending_command

        if pending is None:
            return self.result("no_pending_command")

        matching_fields = (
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

        for field in matching_fields:
            if (
                type(event.get(field)) is not type(pending[field])
                or event.get(field) != pending[field]
            ):
                return self.result(
                    f"event_mismatch:{field}"
                )

        status = event.get("status")

        if status not in (
            "accepted",
            "applied",
            "noop",
            "rejected",
            "expired",
            "failed",
        ):
            return self.result("unknown_event_status")

        timestamp_fields = (
            "source_produced_at_utc",
            "decision_at_utc",
            "received_at_utc",
            "event_at_utc",
        )

        if not all(
            valid_utc(event.get(field))
            for field in timestamp_fields
        ):
            return self.result("invalid_event_utc")

        timestamps = [
            datetime.fromisoformat(
                event[field].replace("Z", "+00:00")
            )
            for field in timestamp_fields
        ]

        if timestamps != sorted(timestamps):
            return self.result("invalid_event_clock_order")

        received_time = event.get(
            "received_simulation_time"
        )

        if type(received_time) is not int or received_time < 0:
            return self.result("invalid_received_time")

        changed_tls = event.get("changed_tls_ids")

        if (
            not isinstance(changed_tls, list)
            or any(
                not isinstance(value, str) or not value
                for value in changed_tls
            )
            or len(set(changed_tls)) != len(changed_tls)
        ):
            return self.result("invalid_changed_tls")

        previous_plan = event.get("previous_plan_id")
        active_plan = event.get("active_plan_id")
        target_plan = pending["target_plan_id"]

        junction_config = self.control["junctions"][
            junction_id
        ]

        allowed_plans = {
            self.control["default_plan_id"],
            junction_config["alternative_plan_id"],
        }

        if status == "applied":
            applied_time = event.get(
                "applied_simulation_time"
            )

            if (
                type(applied_time) is not int
                or not (
                    pending["source_simulation_time"]
                    <= received_time
                    <= applied_time
                    <= pending["valid_until_simulation_time"]
                )
            ):
                return self.result("invalid_application_time")

            if (
                not changed_tls
                or active_plan != target_plan
                or previous_plan != state.active_plan_id
                or active_plan == previous_plan
            ):
                return self.result("invalid_applied_plan")

            if not valid_utc(event.get("applied_at_utc")):
                return self.result("invalid_application_utc")

            applied_utc = datetime.fromisoformat(
                event["applied_at_utc"].replace(
                    "Z", "+00:00"
                )
            )

            if applied_utc != timestamps[-1]:
                return self.result("invalid_application_utc")

            state.active_plan_id = active_plan
            state.last_switch_simulation_time = applied_time
            state.pending_command = None
            state.reset_streaks()

            return self.result("plan_applied")

        if (
            event.get("applied_simulation_time") is not None
            or event.get("applied_at_utc") is not None
        ):
            return self.result("unexpected_application_fields")

        if status == "failed" and changed_tls:
            if active_plan is not None:
                return self.result("invalid_partial_failure")

            state.active_plan_id = None
            state.pending_command = None
            state.reset_streaks()

            return self.result("partial_application_failed")

        if changed_tls or active_plan != previous_plan:
            return self.result("unexpected_plan_change")

        if status == "accepted":
            if active_plan != state.active_plan_id:
                return self.result("accepted_plan_mismatch")

            return self.result("command_accepted")

        if status == "noop":
            if active_plan != target_plan:
                return self.result("invalid_noop_plan")

            state.active_plan_id = active_plan

            state.last_switch_simulation_time = max(
                received_time,
                state.last_switch_simulation_time or 0,
            )

        elif active_plan != state.active_plan_id:
            state.active_plan_id = None
            state.pending_command = None
            state.reset_streaks()

            return self.result("active_plan_unknown")

        if state.active_plan_id not in allowed_plans:
            state.active_plan_id = None

        state.pending_command = None
        state.reset_streaks()

        return self.result(f"command_{status}")
