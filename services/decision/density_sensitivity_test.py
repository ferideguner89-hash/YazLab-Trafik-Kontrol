from collections import Counter, defaultdict
from copy import deepcopy

from services.decision.density import (
    load_config,
    classify_density,
)

from services.decision.density_backtest import (
    read_reference_metrics,
)


THRESHOLD_FACTORS = [
    0.70,
    0.80,
    0.90,
    1.00,
    1.10,
    1.20,
    1.30,
]


def create_test_config(
    original_config,
    factor,
    minimum_matching=None,
):
    config = deepcopy(original_config)

    for junction in config["density"]["junctions"].values():
        for thresholds in junction["thresholds"].values():
            thresholds["medium"] *= factor
            thresholds["high"] *= factor

    if minimum_matching is not None:
        config["density"][
            "minimum_matching_indicators"
        ] = minimum_matching

    return config


def analyze_configuration(metrics, config):
    groups = defaultdict(list)

    for metric in metrics:
        result = classify_density(metric, config)

        if not result["valid"]:
            raise RuntimeError(
                f"Invalid metric: {result['reason']}"
            )

        key = (
            metric["run_id"],
            metric["scenario_id"],
            metric["junction_id"],
        )

        groups[key].append(
            (
                metric["window_id"],
                result["density_level"],
            )
        )

    required_high = config["control"][
        "consecutive_high_windows"
    ]

    results = []

    for key in sorted(
        groups,
        key=lambda item: (item[1], item[2], item[0]),
    ):
        _, scenario, junction = key

        windows = sorted(groups[key])

        counts = Counter(
            level for _, level in windows
        )

        streak = 0
        longest_streak = 0
        first_trigger = None
        previous_window = None

        for window_id, level in windows:
            if previous_window is not None:
                if window_id != previous_window + 1:
                    streak = 0

            if level == "high":
                streak += 1

                longest_streak = max(
                    longest_streak,
                    streak,
                )

                if (
                    streak >= required_high
                    and first_trigger is None
                ):
                    first_trigger = window_id

            else:
                streak = 0

            previous_window = window_id

        results.append({
            "scenario": scenario,
            "junction": junction,
            "low": counts["low"],
            "medium": counts["medium"],
            "high": counts["high"],
            "longest_streak": longest_streak,
            "first_trigger": first_trigger,
        })

    return results


def print_results(results):
    header = (
        f"{'Scenario':<10}"
        f"{'Junction':<10}"
        f"{'Low':>7}"
        f"{'Medium':>9}"
        f"{'High':>7}"
        f"{'Max streak':>13}"
        f"{'Trigger':>10}"
    )

    print(header)
    print("-" * len(header))

    for row in results:
        trigger = row["first_trigger"]

        if trigger is None:
            trigger = "-"

        print(
            f"{row['scenario']:<10}"
            f"{row['junction']:<10}"
            f"{row['low']:>7}"
            f"{row['medium']:>9}"
            f"{row['high']:>7}"
            f"{row['longest_streak']:>13}"
            f"{str(trigger):>10}"
        )

    print(
        "Total low:",
        sum(row["low"] for row in results),
    )

    print(
        "Total medium:",
        sum(row["medium"] for row in results),
    )

    print(
        "Total high:",
        sum(row["high"] for row in results),
    )


def main():
    original_config = load_config()

    metrics = read_reference_metrics(
        original_config
    )

    assert len(metrics) == 1080

    print("\n========== THRESHOLD SENSITIVITY ==========")

    for factor in THRESHOLD_FACTORS:
        test_config = create_test_config(
            original_config,
            factor,
        )

        results = analyze_configuration(
            metrics,
            test_config,
        )

        print(f"\nThreshold factor: {factor:.2f}")

        print_results(results)

    print("\n========== INDICATOR RULE SENSITIVITY ==========")

    for minimum_matching in [1, 2, 3]:
        test_config = create_test_config(
            original_config,
            factor=1.0,
            minimum_matching=minimum_matching,
        )

        results = analyze_configuration(
            metrics,
            test_config,
        )

        print(
            "\nMinimum matching indicators:",
            minimum_matching,
        )

        print_results(results)

    print("\nDENSITY SENSITIVITY ANALYSIS COMPLETED")


if __name__ == "__main__":
    main()