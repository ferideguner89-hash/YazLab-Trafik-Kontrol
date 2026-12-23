import json
import os
from pathlib import Path


def get_default_config_dir():
    module_dir = Path(__file__).resolve().parent

    candidates = [
        module_dir / "config",
        module_dir.parent.parent / "config",
    ]

    for candidate in candidates:
        if candidate.is_dir():
            return candidate

    raise FileNotFoundError(
        "Configuration directory not found"
    )


def read_json_config(filename, env_name):
    override = os.getenv(env_name)

    if override:
        config_path = Path(override)
    else:
        config_path = (
            get_default_config_dir() / filename
        )

    with config_path.open(
        "r",
        encoding="utf-8-sig",
    ) as file:
        config = json.load(file)

    if not isinstance(config, dict):
        raise ValueError(
            f"Invalid configuration: {config_path}"
        )

    return config


def validate_lane_list(lanes, field_name):
    if not isinstance(lanes, list) or not lanes:
        raise ValueError(
            f"{field_name} must be a non-empty list"
        )

    if any(
        not isinstance(lane, str)
        or not lane.strip()
        for lane in lanes
    ):
        raise ValueError(
            f"{field_name} contains invalid lane IDs"
        )

    if len(lanes) != len(set(lanes)):
        raise ValueError(
            f"{field_name} contains duplicate lane IDs"
        )

    return tuple(lanes)


def load_network_config():
    measurement_config = read_json_config(
        "ortak_olcum_tanimi.json",
        "MEASUREMENT_CONFIG_PATH",
    )

    plan_catalog = read_json_config(
        "sinyal_plan_katalogu_v2.json",
        "PLAN_CATALOG_PATH",
    )

    catalog_junctions = plan_catalog["junctions"]

    if not measurement_config:
        raise ValueError(
            "Measurement configuration is empty"
        )

    if set(measurement_config) != set(catalog_junctions):
        raise ValueError(
            "Junction IDs differ between "
            "measurement configuration and plan catalog"
        )

    measurement_lanes = {}
    approach_lanes = {}

    for junction_id, details in measurement_config.items():
        measured = validate_lane_list(
            details["measurement_lanes"],
            f"{junction_id}.measurement_lanes",
        )

        priority = validate_lane_list(
            catalog_junctions[junction_id][
                "priority_measurement_lanes"
            ],
            f"{junction_id}.priority_measurement_lanes",
        )

        if not set(priority).issubset(set(measured)):
            raise ValueError(
                f"Priority lanes are not a subset "
                f"of measurement lanes: {junction_id}"
            )

        measurement_lanes[junction_id] = measured
        approach_lanes[junction_id] = priority

    expected_lane_counts = {
        junction_id: len(lanes)
        for junction_id, lanes
        in measurement_lanes.items()
    }

    return {
        "measurement_lanes": measurement_lanes,
        "approach_lanes": approach_lanes,
        "expected_lane_counts": expected_lane_counts,
    }


def validate_window_config(metrics_config):
    sample_interval = metrics_config[
        "sample_interval_s"
    ]

    window_size = metrics_config[
        "window_size_s"
    ]

    for name, value in (
        ("sample_interval_s", sample_interval),
        ("window_size_s", window_size),
    ):
        if type(value) is not int or value <= 0:
            raise ValueError(
                f"{name} must be a positive integer"
            )

    if window_size % sample_interval != 0:
        raise ValueError(
            "Window size must be divisible "
            "by sample interval"
        )

    return {
        "sample_interval_s": sample_interval,
        "window_size_s": window_size,
        "expected_snapshot_count": (
            window_size // sample_interval
        ),
    }


def load_streaming_config():
    config = read_json_config(
        "streaming_config.json",
        "STREAMING_CONFIG_PATH",
    )

    validate_window_config(config["metrics"])

    return config


def load_window_config():
    config = load_streaming_config()

    return validate_window_config(
        config["metrics"]
    )