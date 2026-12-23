import json
import math
import os
from pathlib import Path


def load_config(config_path=None):
    default_path = (
        Path(__file__).resolve().parents[2]
        / "config"
        / "decision_config.json"
    )

    path = config_path or os.getenv(
        "DECISION_CONFIG_PATH",
        str(default_path),
    )

    with open(path, "r", encoding="utf-8") as file:
        return json.load(file)


def is_valid_number(value):
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(value)
        and value >= 0
    )


def classify_indicator(value, thresholds):
    if value >= thresholds["high"]:
        return "high"

    if value >= thresholds["medium"]:
        return "medium"

    return "low"


def invalid_result(junction_id, reason):
    return {
        "junction_id": junction_id,
        "valid": False,
        "density_level": None,
        "indicator_levels": {},
        "high_indicator_count": 0,
        "medium_or_high_indicator_count": 0,
        "calibration_status": None,
        "reason": reason,
    }


def _classify_density(metric, config, density_section):
    junction_id = metric.get("junction_id")

    metrics_config = config["metrics"]
    density_config = config[density_section]

    # Metrik sema surumu kontrolu
    if metric.get("schema_version") != metrics_config["schema_version"]:
        return invalid_result(
            junction_id,
            "unsupported_schema_version",
        )

    # Pencere butunlugu kontrolu
    if metrics_config["require_complete_window"]:
        if metric.get("window_complete") is not True:
            return invalid_result(
                junction_id,
                "incomplete_window",
            )

    # Kavsak tanimi kontrolu
    junctions = density_config["junctions"]

    if junction_id not in junctions:
        return invalid_result(
            junction_id,
            "unknown_junction",
        )

    junction_config = junctions[junction_id]
    thresholds = junction_config["thresholds"]

    indicator_levels = {}

    # Her gostergenin ayri siniflandirilmasi
    for indicator_name, indicator_thresholds in thresholds.items():
        value = metric.get(indicator_name)

        if not is_valid_number(value):
            return invalid_result(
                junction_id,
                f"invalid_indicator:{indicator_name}",
            )

        if (
            indicator_name.endswith("_pct")
            and value > 100
        ):
            return invalid_result(
                junction_id,
                f"invalid_indicator:{indicator_name}",
            )

        indicator_levels[indicator_name] = classify_indicator(
            value,
            indicator_thresholds,
        )

    # Yuksek seviyedeki gostergelerin sayisi
    high_count = sum(
        level == "high"
        for level in indicator_levels.values()
    )

    # Orta veya yuksek seviyedeki gostergelerin sayisi
    medium_or_high_count = sum(
        level in ("medium", "high")
        for level in indicator_levels.values()
    )

    minimum_matching = density_config[
        "minimum_matching_indicators"
    ]

    # Nihai yogunluk sinifi
    if high_count >= minimum_matching:
        density_level = "high"
    elif medium_or_high_count >= minimum_matching:
        density_level = "medium"
    else:
        density_level = "low"

    return {
        "junction_id": junction_id,
        "valid": True,
        "density_level": density_level,
        "indicator_levels": indicator_levels,
        "high_indicator_count": high_count,
        "medium_or_high_indicator_count": medium_or_high_count,
        "calibration_status": junction_config[
            "calibration_status"
        ],
        "reason": "classified",
    }

def classify_density(metric, config):
    """Classify density using target approach metrics."""
    return _classify_density(
        metric,
        config,
        "density",
    )


def classify_approach_density(metric, config):
    """Classify target approach density."""
    return classify_density(metric, config)


def classify_junction_density(metric, config):
    """Classify junction-wide density."""
    return _classify_density(
        metric,
        config,
        "junction_density",
    )


def classify_traffic_density(metric, config):
    """Evaluate junction-wide and approach density together."""

    junction_result = classify_junction_density(
        metric,
        config,
    )

    approach_result = classify_approach_density(
        metric,
        config,
    )

    return {
        "junction_id": metric.get("junction_id"),
        "valid": (
            junction_result["valid"]
            and approach_result["valid"]
        ),
        "junction_density_level": (
            junction_result["density_level"]
        ),
        "approach_density_level": (
            approach_result["density_level"]
        ),
        "junction_result": junction_result,
        "approach_result": approach_result,
    }