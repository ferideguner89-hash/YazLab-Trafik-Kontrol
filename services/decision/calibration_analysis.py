import json
import math
from collections import Counter, defaultdict
from pathlib import Path

from services.decision.density import (
    load_config,
    classify_traffic_density,
)


INPUT_DIR = (
    Path.home()
    / "YazLab-Kalibrasyon-Sonuclar"
    / "calibration_metrics"
)

EXPECTED_SCENARIOS = {
    "K3_TEST",
    "MEDIUM_TEST",
    "MULTI_TEST",
}

EXPECTED_WINDOWS = 1080

ANALYSIS_FIELDS = [
    # Junction-wide metrics
    "avg_vehicle_count",
    "avg_queue_extent_m",
    "avg_occupancy_pct",
    "avg_halting_count",
    "avg_waiting_time_s",
    "avg_speed_mps",

    # Target approach metrics
    "approach_avg_vehicle_count",
    "approach_avg_queue_m",
    "approach_avg_occupancy_pct",
    "approach_avg_halting_count",
]


def require(condition, message):
    if not condition:
        raise ValueError(message)


def read_metrics():
    files = sorted(INPUT_DIR.glob("*.json"))

    require(
        bool(files),
        "Calibration metric files not found",
    )

    metrics = []

    for path in files:
        with path.open("r", encoding="utf-8") as file:
            for line in file:
                if line.strip():
                    metrics.append(json.loads(line))

    require(
        len(metrics) == EXPECTED_WINDOWS,
        "Unexpected calibration window count",
    )

    require(
        all(metric["seed"] == 42 for metric in metrics),
        "Validation seed detected in calibration data",
    )

    require(
        {metric["scenario_id"] for metric in metrics}
        == EXPECTED_SCENARIOS,
        "Unexpected calibration scenarios",
    )

    require(
        all(
            metric["schema_version"] == 2
            and metric["window_complete"] is True
            and metric["control_mode"] == "fixed"
            for metric in metrics
        ),
        "Invalid calibration metrics",
    )

    keys = {
        (
            metric["run_id"],
            metric["junction_id"],
            metric["window_id"],
        )
        for metric in metrics
    }

    require(
        len(keys) == EXPECTED_WINDOWS,
        "Duplicate metric windows",
    )

    return metrics


def percentile(values, probability):
    values = sorted(values)

    if not values:
        return None

    position = (len(values) - 1) * probability

    lower = math.floor(position)
    upper = math.ceil(position)

    if lower == upper:
        return values[lower]

    fraction = position - lower

    return (
        values[lower]
        + fraction * (values[upper] - values[lower])
    )


def calculate_statistics(metrics, field):
    values = [
        metric[field]
        for metric in metrics
        if metric[field] is not None
    ]

    if not values:
        return None

    return {
        "valid": len(values),
        "min": min(values),
        "mean": sum(values) / len(values),
        "p50": percentile(values, 0.50),
        "p75": percentile(values, 0.75),
        "p90": percentile(values, 0.90),
        "p95": percentile(values, 0.95),
        "max": max(values),
    }


def format_value(value):
    if value is None:
        return "N/A"

    return f"{value:.3f}"


def analyze_statistics(groups):
    print("\n========== METRIC DISTRIBUTIONS ==========")

    for field in ANALYSIS_FIELDS:
        print(f"\n--- {field} ---")

        print(
            f"{'Scenario':<13}"
            f"{'Junction':<10}"
            f"{'Valid':>7}"
            f"{'Min':>10}"
            f"{'Mean':>10}"
            f"{'P50':>10}"
            f"{'P75':>10}"
            f"{'P90':>10}"
            f"{'P95':>10}"
            f"{'Max':>10}"
        )

        for (scenario, junction), metrics in sorted(
            groups.items()
        ):
            stats = calculate_statistics(metrics, field)

            if stats is None:
                print(
                    f"{scenario:<13}"
                    f"{junction:<10}"
                    "No valid values"
                )
                continue

            print(
                f"{scenario:<13}"
                f"{junction:<10}"
                f"{stats['valid']:>7}"
                f"{format_value(stats['min']):>10}"
                f"{format_value(stats['mean']):>10}"
                f"{format_value(stats['p50']):>10}"
                f"{format_value(stats['p75']):>10}"
                f"{format_value(stats['p90']):>10}"
                f"{format_value(stats['p95']):>10}"
                f"{format_value(stats['max']):>10}"
            )


def summarize_density(levels, required_streak, window_size):
    counts = Counter(levels.values())

    current_streak = 0
    longest_streak = 0

    first_high_window = None
    first_trigger_window = None
    previous_window = None

    for window_id, level in sorted(levels.items()):

        if (
            previous_window is not None
            and window_id != previous_window + 1
        ):
            current_streak = 0

        if level == "high":
            current_streak += 1

            if first_high_window is None:
                first_high_window = window_id

            longest_streak = max(
                longest_streak,
                current_streak,
            )

            if (
                current_streak >= required_streak
                and first_trigger_window is None
            ):
                first_trigger_window = window_id

        else:
            current_streak = 0

        previous_window = window_id

    return {
        "windows": len(levels),
        "low": counts["low"],
        "medium": counts["medium"],
        "high": counts["high"],
        "low_pct": round(
            counts["low"] / len(levels) * 100, 2
        ),
        "medium_pct": round(
            counts["medium"] / len(levels) * 100, 2
        ),
        "high_pct": round(
            counts["high"] / len(levels) * 100, 2
        ),
        "first_high_window": first_high_window,
        "longest_high_streak": longest_streak,
        "longest_high_duration_s": (
            longest_streak * window_size
        ),
        "first_trigger_window": first_trigger_window,
        "first_trigger_time_s": (
            first_trigger_window * window_size
            if first_trigger_window is not None
            else None
        ),
    }


def analyze_density(groups, config):
    print("\n========== DUAL DENSITY CLASSIFICATION ==========")

    required_streak = config["control"][
        "consecutive_high_windows"
    ]

    window_size = config["metrics"][
        "window_size_s"
    ]

    scopes = (
        "junction",
        "approach",
        "both_high",
    )

    total_counts = {
        scope: Counter()
        for scope in scopes
    }

    classified_windows = {
        scope: {}
        for scope in scopes
    }

    total_combinations = Counter()
    total_agreement = 0

    for (scenario, junction), metrics in sorted(
        groups.items()
    ):
        levels = {
            scope: {}
            for scope in scopes
        }

        combinations = Counter()
        agreement_count = 0

        for metric in sorted(
            metrics,
            key=lambda item: item["window_id"],
        ):
            result = classify_traffic_density(
                metric,
                config,
            )

            require(
                result["valid"],
                f"Invalid dual density result: {result}",
            )

            window_id = metric["window_id"]

            junction_level = result[
                "junction_density_level"
            ]

            approach_level = result[
                "approach_density_level"
            ]

            combination = (
                f"{junction_level}/{approach_level}"
            )

            combinations[combination] += 1
            total_combinations[combination] += 1

            if junction_level == approach_level:
                agreement_count += 1
                total_agreement += 1

            if (
                junction_level == "high"
                and approach_level == "high"
            ):
                combined_level = "high"

            elif (
                junction_level == "low"
                and approach_level == "low"
            ):
                combined_level = "low"

            else:
                combined_level = "medium"

            window_levels = {
                "junction": junction_level,
                "approach": approach_level,
                "both_high": combined_level,
            }

            for scope, level in window_levels.items():
                levels[scope][window_id] = level

                total_counts[scope][level] += 1

                classified_windows[scope][
                    (scenario, junction, window_id)
                ] = level

        print(f"\n--- {scenario} | {junction} ---")

        for scope in scopes:
            summary = summarize_density(
                levels[scope],
                required_streak,
                window_size,
            )

            print(
                scope.upper(),
                json.dumps(summary),
            )

        print(
            "Agreement:",
            f"{agreement_count}/{len(metrics)}",
            f"({agreement_count / len(metrics) * 100:.2f}%)",
        )

        print(
            "Level combinations:",
            json.dumps(
                dict(sorted(combinations.items()))
            ),
        )

    print("\n========== TOTAL DENSITY COUNTS ==========")

    for scope in scopes:
        print(f"\n--- {scope.upper()} ---")

        require(
            sum(total_counts[scope].values())
            == EXPECTED_WINDOWS,
            f"Classification count mismatch: {scope}",
        )

        for level in ("low", "medium", "high"):
            count = total_counts[scope][level]

            print(
                f"{level}: {count} "
                f"({count / EXPECTED_WINDOWS * 100:.2f}%)"
            )

    print("\n========== CLASSIFICATION AGREEMENT ==========")

    print(
        "Total agreement:",
        f"{total_agreement}/{EXPECTED_WINDOWS}",
        f"({total_agreement / EXPECTED_WINDOWS * 100:.2f}%)",
    )

    print(
        "Total level combinations:",
        json.dumps(
            dict(sorted(total_combinations.items()))
        ),
    )

    if not any(scenario == "MULTI_TEST" for scenario, _ in groups):
        print("\nMulti-junction analysis: Not applicable")
        print("\nALL DUAL DENSITY ANALYSIS CHECKS PASSED")
        return

    print("\n========== MULTI-JUNCTION ANALYSIS ==========")

    for scope in scopes:

        simultaneous_high = [
            window_id
            for window_id in range(1, 121)
            if classified_windows[scope].get(
                ("MULTI_TEST", "K1", window_id)
            ) == "high"
            and classified_windows[scope].get(
                ("MULTI_TEST", "K2", window_id)
            ) == "high"
        ]

        print(f"\n--- {scope.upper()} ---")

        print(
            "K1 and K2 simultaneous high windows:",
            len(simultaneous_high),
        )

        print(
            "First simultaneous high window:",
            simultaneous_high[0]
            if simultaneous_high
            else None,
        )

        print(
            "Total simultaneous high duration_s:",
            len(simultaneous_high) * window_size,
        )

    print("\nALL DUAL DENSITY ANALYSIS CHECKS PASSED")

def main():
    config = load_config()
    metrics = read_metrics()

    groups = defaultdict(list)

    for metric in metrics:
        key = (
            metric["scenario_id"],
            metric["junction_id"],
        )

        groups[key].append(metric)

    require(
        len(groups) == 9,
        "Unexpected calibration group count",
    )

    for key, group in groups.items():
        require(
            len(group) == 120,
            f"Unexpected group size: {key}",
        )

        require(
            {metric["window_id"] for metric in group}
            == set(range(1, 121)),
            f"Invalid window sequence: {key}",
        )

    print("========== CALIBRATION DATA ==========")
    print("Total windows:", len(metrics))
    print("Groups:", len(groups))
    print("Seed: 42")
    print("Validation data accessed: No")

    analyze_statistics(groups)
    analyze_density(groups, config)

    print("\nCALIBRATION ANALYSIS COMPLETED")


if __name__ == "__main__":
    main()