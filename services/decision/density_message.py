from .decision_engine import canonical_uuid


METRIC_FIELDS = (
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
)


def build_density_message(metric, density):
    """Build the agreed 17-field density message."""

    if not isinstance(metric, dict):
        return None

    if not isinstance(density, dict):
        return None

    if not canonical_uuid(metric.get("run_id")):
        return None

    if metric.get("junction_id") not in ("K1", "K2", "K3"):
        return None

    if not all(field in metric for field in METRIC_FIELDS):
        return None

    metric_id = metric["metric_id"]

    if not isinstance(metric_id, str) or not metric_id:
        return None

    if type(metric["window_id"]) is not int:
        return None

    if type(metric["window_end_s"]) is not int:
        return None

    if metric["window_id"] <= 0 or metric["window_end_s"] <= 0:
        return None

    valid = density["valid"] is True

    junction_level = density["junction_density_level"]
    approach_level = density["approach_density_level"]

    message = {
        field: metric[field]
        for field in METRIC_FIELDS
    }

    message.update({
        "valid": valid,
        "junction_density_level": junction_level,
        "approach_density_level": approach_level,
        "junction_result": density["junction_result"],
        "approach_result": density["approach_result"],
        "both_high": (
            valid
            and junction_level == "high"
            and approach_level == "high"
        ),
        "both_low": (
            valid
            and junction_level == "low"
            and approach_level == "low"
        ),
    })

    return message
