import argparse
import hashlib

from collections import Counter, defaultdict
from pathlib import Path

from services.decision.density import (
    load_config,
    classify_traffic_density,
)

from services.decision.calibration_analysis import (
    summarize_density,
)

from services.decision.validation_analysis import (
    combine_levels,
)

from services.spark.metrics_regression_test import (
    DATASETS,
    load_dataset,
    require,
)


REPO_ROOT = Path(__file__).resolve().parents[2]


FROZEN_CONFIG_PATH = (
    REPO_ROOT
    / "docs"
    / "calibration"
    / "decision_config_frozen_seed42.json"
)


CURRENT_CONFIG_PATH = (
    REPO_ROOT
    / "config"
    / "decision_config.json"
)


EXPECTED_CONFIG_SHA256 = (
    "33A252CADFDF9959FC3E725A8D7DBC59D"
    "F48B0E1F28CF57F6A2A23B7EAB40325"
)


EXPECTED_GROUP_COUNTS = {
    "calibration_metrics": 9,
    "validation_metrics": 30,
}


SCOPES = (
    "junction",
    "approach",
    "both_high",
)


VALID_LEVELS = {
    "low",
    "medium",
    "high",
}


def sha256_file(path):
    return hashlib.sha256(
        path.read_bytes()
    ).hexdigest().upper()


def verify_config_integrity():
    for path in (
        FROZEN_CONFIG_PATH,
        CURRENT_CONFIG_PATH,
    ):
        require(
            path.is_file(),
            f"Config file not found: {path}",
        )

        actual_hash = sha256_file(path)

        require(
            actual_hash == EXPECTED_CONFIG_SHA256,
            f"Config SHA256 mismatch: {path}, "
            f"actual={actual_hash}",
        )

    print("Frozen config SHA256: VERIFIED")
    print("Current config SHA256: VERIFIED")


def classify_window(metric, config):
    result = classify_traffic_density(
        metric,
        config,
    )

    require(
        result["valid"] is True,
        f"Invalid density result: {result}",
    )

    junction_level = result[
        "junction_density_level"
    ]

    approach_level = result[
        "approach_density_level"
    ]

    require(
        junction_level in VALID_LEVELS,
        f"Invalid junction level: "
        f"{junction_level}",
    )

    require(
        approach_level in VALID_LEVELS,
        f"Invalid approach level: "
        f"{approach_level}",
    )

    combined_level = combine_levels(
        junction_level,
        approach_level,
    )

    require(
        combined_level in VALID_LEVELS,
        f"Invalid combined level: "
        f"{combined_level}",
    )

    levels = {
        "junction": junction_level,
        "approach": approach_level,
        "both_high": combined_level,
    }

    return result, levels


def create_group_levels():
    return {
        scope: {}
        for scope in SCOPES
    }


def add_group_levels(
    groups,
    key,
    levels,
):
    group_key = key[:-1]
    window_id = key[-1]

    group = groups[group_key]

    for scope in SCOPES:
        require(
            window_id not in group[scope],
            f"Duplicate group window: "
            f"{group_key}, {window_id}",
        )

        group[scope][window_id] = (
            levels[scope]
        )


def validate_group_sequences(
    groups,
    dataset_name,
):
    expected_groups = (
        EXPECTED_GROUP_COUNTS[dataset_name]
    )

    require(
        len(groups) == expected_groups,
        f"Unexpected group count: "
        f"{dataset_name}, "
        f"{len(groups)} != {expected_groups}",
    )

    expected_windows = set(
        range(1, 121)
    )

    for group_key, group in groups.items():
        for scope in SCOPES:
            require(
                set(group[scope])
                == expected_windows,
                f"Invalid window sequence: "
                f"{group_key}, {scope}",
            )


def compare_group_summaries(
    reference_groups,
    candidate_groups,
    config,
):
    require(
        set(reference_groups)
        == set(candidate_groups),
        "Density group keys differ",
    )

    required_streak = config["control"][
        "consecutive_high_windows"
    ]

    window_size = config["metrics"][
        "window_size_s"
    ]

    compared_summaries = 0
    summary_mismatches = 0

    reference_trigger_groups = Counter()
    candidate_trigger_groups = Counter()

    for group_key in sorted(
        reference_groups,
        key=repr,
    ):
        for scope in SCOPES:
            old_summary = summarize_density(
                reference_groups[
                    group_key
                ][scope],
                required_streak,
                window_size,
            )

            new_summary = summarize_density(
                candidate_groups[
                    group_key
                ][scope],
                required_streak,
                window_size,
            )

            compared_summaries += 1

            if (
                old_summary[
                    "first_trigger_window"
                ]
                is not None
            ):
                reference_trigger_groups[
                    scope
                ] += 1

            if (
                new_summary[
                    "first_trigger_window"
                ]
                is not None
            ):
                candidate_trigger_groups[
                    scope
                ] += 1

            if old_summary != new_summary:
                summary_mismatches += 1

                print(
                    "GROUP SUMMARY MISMATCH:",
                    group_key,
                    scope,
                )

                print("Reference:", old_summary)
                print("Candidate:", new_summary)

    return {
        "compared_summaries": (
            compared_summaries
        ),
        "summary_mismatches": (
            summary_mismatches
        ),
        "reference_trigger_groups": (
            reference_trigger_groups
        ),
        "candidate_trigger_groups": (
            candidate_trigger_groups
        ),
    }


def compare_density_dataset(
    reference,
    candidate,
    dataset_name,
    config,
):
    require(
        set(reference) == set(candidate),
        f"Metric keys differ: {dataset_name}",
    )

    reference_counts = {
        scope: Counter()
        for scope in SCOPES
    }

    candidate_counts = {
        scope: Counter()
        for scope in SCOPES
    }

    reference_groups = defaultdict(
        create_group_levels
    )

    candidate_groups = defaultdict(
        create_group_levels
    )

    result_mismatches = 0

    level_mismatches = Counter()

    compared_windows = 0

    print(
        f"\n========== "
        f"{dataset_name.upper()} "
        f"=========="
    )

    for key in sorted(
        reference,
        key=repr,
    ):
        old_result, old_levels = (
            classify_window(
                reference[key],
                config,
            )
        )

        new_result, new_levels = (
            classify_window(
                candidate[key],
                config,
            )
        )

        compared_windows += 1

        if old_result != new_result:
            result_mismatches += 1

            if result_mismatches <= 20:
                print(
                    "CLASSIFICATION RESULT "
                    "MISMATCH:",
                    key,
                )

                print("Reference:", old_result)
                print("Candidate:", new_result)

        for scope in SCOPES:
            old_level = old_levels[scope]
            new_level = new_levels[scope]

            reference_counts[
                scope
            ][old_level] += 1

            candidate_counts[
                scope
            ][new_level] += 1

            if old_level != new_level:
                level_mismatches[scope] += 1

                if level_mismatches[scope] <= 20:
                    print(
                        "DENSITY LEVEL MISMATCH:",
                        key,
                        scope,
                        old_level,
                        new_level,
                    )

        add_group_levels(
            reference_groups,
            key,
            old_levels,
        )

        add_group_levels(
            candidate_groups,
            key,
            new_levels,
        )

    validate_group_sequences(
        reference_groups,
        dataset_name,
    )

    validate_group_sequences(
        candidate_groups,
        dataset_name,
    )

    summary_result = compare_group_summaries(
        reference_groups,
        candidate_groups,
        config,
    )

    print(
        "Compared windows:",
        compared_windows,
    )

    print(
        "Full classification result mismatches:",
        result_mismatches,
    )

    print(
        "Compared density levels:",
        compared_windows * len(SCOPES),
    )

    for scope in SCOPES:
        print(f"\n--- {scope.upper()} ---")

        for level in (
            "low",
            "medium",
            "high",
        ):
            print(
                f"{level}: "
                f"reference="
                f"{reference_counts[scope][level]}, "
                f"candidate="
                f"{candidate_counts[scope][level]}"
            )

        print(
            "Level mismatches:",
            level_mismatches[scope],
        )

        print(
            "Reference theoretical trigger groups:",
            summary_result[
                "reference_trigger_groups"
            ][scope],
        )

        print(
            "Candidate theoretical trigger groups:",
            summary_result[
                "candidate_trigger_groups"
            ][scope],
        )

    print(
        "\nCompared groups:",
        len(reference_groups),
    )

    print(
        "Compared group summaries:",
        summary_result[
            "compared_summaries"
        ],
    )

    print(
        "Group summary mismatches:",
        summary_result[
            "summary_mismatches"
        ],
    )

    total_level_mismatches = sum(
        level_mismatches.values()
    )

    passed = (
        result_mismatches == 0
        and total_level_mismatches == 0
        and summary_result[
            "summary_mismatches"
        ] == 0
    )

    print(
        "Dataset result:",
        "PASSED" if passed else "FAILED",
    )

    return {
        "passed": passed,
        "compared_windows": compared_windows,
        "compared_levels": (
            compared_windows * len(SCOPES)
        ),
        "result_mismatches": (
            result_mismatches
        ),
        "level_mismatches": (
            total_level_mismatches
        ),
        "compared_groups": (
            len(reference_groups)
        ),
        "compared_summaries": (
            summary_result[
                "compared_summaries"
            ]
        ),
        "summary_mismatches": (
            summary_result[
                "summary_mismatches"
            ]
        ),
    }


def main():
    parser = argparse.ArgumentParser(
        description=(
            "Compare density classification "
            "of reference and candidate "
            "Spark metrics."
        )
    )

    parser.add_argument(
        "--reference-dir",
        type=Path,
        required=True,
    )

    parser.add_argument(
        "--candidate-dir",
        type=Path,
        required=True,
    )

    args = parser.parse_args()

    reference_dir = (
        args.reference_dir.resolve()
    )

    candidate_dir = (
        args.candidate_dir.resolve()
    )

    require(
        reference_dir != candidate_dir,
        "Reference and candidate directories "
        "must be different",
    )

    print(
        "Reference directory:",
        reference_dir,
    )

    print(
        "Candidate directory:",
        candidate_dir,
    )

    print(
        "Frozen config:",
        FROZEN_CONFIG_PATH,
    )

    verify_config_integrity()

    config = load_config(
        FROZEN_CONFIG_PATH
    )

    require(
        config["control"]["enabled"] is False,
        "Expected frozen disabled control",
    )

    results = []

    for (
        dataset_name,
        expected_count,
    ) in DATASETS.items():
        reference = load_dataset(
            reference_dir,
            dataset_name,
            expected_count,
        )

        candidate = load_dataset(
            candidate_dir,
            dataset_name,
            expected_count,
        )

        result = compare_density_dataset(
            reference,
            candidate,
            dataset_name,
            config,
        )

        results.append(result)

    print(
        "\n========== "
        "DENSITY REGRESSION SUMMARY "
        "=========="
    )

    for field in (
        "compared_windows",
        "compared_levels",
        "result_mismatches",
        "level_mismatches",
        "compared_groups",
        "compared_summaries",
        "summary_mismatches",
    ):
        total = sum(
            result[field]
            for result in results
        )

        print(f"{field}: {total}")

    verify_config_integrity()

    require(
        all(
            result["passed"]
            for result in results
        ),
        "DENSITY REGRESSION FAILED",
    )

    print("Control command publishing: Not used")

    print(
        "\nALL DENSITY REGRESSION "
        "CHECKS PASSED"
    )


if __name__ == "__main__":
    main()