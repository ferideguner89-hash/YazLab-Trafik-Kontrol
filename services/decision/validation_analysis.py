import hashlib
import json
from collections import Counter, defaultdict
from pathlib import Path

from services.decision.density import (
    load_config,
    classify_traffic_density,
)

from services.decision.calibration_analysis import (
    require,
    summarize_density,
)


BASE_DIR = Path.home() / "YazLab-Kalibrasyon-Sonuclar"

INPUT_DIR = BASE_DIR / "validation_metrics"

CONFIG_PATH = BASE_DIR / "decision_config_frozen_seed42.json"

POLICY_PATH = BASE_DIR / "validation_policy_seed42.json"

OUTPUT_PATH = BASE_DIR / "validation_analysis_report.json"

CURRENT_CONFIG_PATH = (
    Path(__file__).resolve().parents[2]
    / "config"
    / "decision_config.json"
)

EXPECTED_CONFIG_HASH = (
    "33A252CADFDF9959FC3E725A8D7DBC59D"
    "F48B0E1F28CF57F6A2A23B7EAB40325"
)

EXPECTED_SEEDS = {43, 44}

EXPECTED_SCENARIOS = {
    "S1",
    "S2",
    "S3",
    "K3_TEST",
    "MEDIUM_TEST",
}

EXPECTED_JUNCTIONS = {"K1", "K2", "K3"}

EXPECTED_WINDOWS = 3600

WINDOWS_PER_GROUP = 120

SCOPES = ("junction", "approach", "both_high")

LEVELS = ("low", "medium", "high")


def sha256_file(path):
    return hashlib.sha256(
        path.read_bytes()
    ).hexdigest().upper()


def verify_frozen_config():
    frozen_hash = sha256_file(CONFIG_PATH)
    current_hash = sha256_file(CURRENT_CONFIG_PATH)

    require(
        frozen_hash == EXPECTED_CONFIG_HASH,
        "Frozen configuration hash mismatch",
    )

    require(
        current_hash == frozen_hash,
        "Current configuration differs from frozen configuration",
    )

    with POLICY_PATH.open(
        "r",
        encoding="utf-8-sig",
    ) as file:
        policy = json.load(file)

    config = load_config(CONFIG_PATH)

    require(
        policy["config_sha256"] == frozen_hash,
        "Policy configuration hash mismatch",
    )

    require(
        policy["calibration_seed"] == 42
        and set(policy["validation_seeds"]) == EXPECTED_SEEDS
        and policy["thresholds_locked"] is True,
        "Invalid validation policy",
    )

    require(
        policy["high_policy"] == "BOTH_HIGH"
        and policy["low_policy"] == "BOTH_LOW"
        and policy["other_policy"] == "KEEP_CURRENT_PLAN",
        "Unexpected control policy",
    )

    for field in (
        "consecutive_high_windows",
        "consecutive_low_windows",
        "minimum_switch_interval_s",
        "command_validity_s",
    ):
        require(
            policy[field] == config["control"][field],
            f"Policy mismatch: {field}",
        )

    enabled_junctions = {
        junction
        for junction, settings
        in config["control"]["junctions"].items()
        if settings["enabled"] is True
    }

    require(
        enabled_junctions == {"K1", "K2"}
        and set(policy["enabled_junctions"]) == {"K1", "K2"}
        and set(policy["disabled_junctions"]) == {"K3"}
        and config["control"]["junctions"]["K3"]["enabled"] is False,
        "Unexpected junction control settings",
    )

    require(
        policy["expected_validation_windows"] == EXPECTED_WINDOWS,
        "Unexpected policy window count",
    )

    require(
        config["control"]["enabled"] is False,
        "Control must remain disabled during validation",
    )

    print("Frozen configuration SHA256:", frozen_hash)
    print("Configuration integrity: PASSED")
    print("Frozen control policy: PASSED")

    return config


def read_metrics():
    files = sorted(INPUT_DIR.glob("*.json"))

    require(
        bool(files),
        "Validation metric files not found",
    )

    metrics = []

    for path in files:
        with path.open("r", encoding="utf-8") as file:
            for line in file:
                if line.strip():
                    metrics.append(json.loads(line))

    return metrics


def validate_and_group(metrics):
    require(
        len(metrics) == EXPECTED_WINDOWS,
        f"Unexpected validation window count: {len(metrics)}",
    )

    require(
        {metric["seed"] for metric in metrics}
        == EXPECTED_SEEDS,
        "Unexpected validation seeds",
    )

    require(
        {metric["scenario_id"] for metric in metrics}
        == EXPECTED_SCENARIOS,
        "Unexpected validation scenarios",
    )

    groups = defaultdict(list)
    unique_keys = set()
    run_identities = {}
    scenario_seed_runs = defaultdict(set)
    seed_counts = Counter()

    for metric in metrics:
        require(
            metric["schema_version"] == 2
            and metric["window_complete"] is True
            and metric["control_mode"] == "fixed"
            and metric["plan_id"] == "fixed_offset45",
            "Invalid validation metric",
        )

        scenario = metric["scenario_id"]
        seed = metric["seed"]
        junction = metric["junction_id"]
        run_id = metric["run_id"]
        window_id = metric["window_id"]

        require(
            junction in EXPECTED_JUNCTIONS,
            f"Unexpected junction: {junction}",
        )

        require(
            isinstance(run_id, str) and bool(run_id.strip()),
            "Invalid run ID",
        )

        require(
            type(window_id) is int
            and 1 <= window_id <= WINDOWS_PER_GROUP,
            f"Invalid window ID: {window_id}",
        )

        require(
            metric["window_start_s"] == (window_id - 1) * 30
            and metric["window_end_s"] == window_id * 30
            and metric["snapshot_count"] == 6
            and metric["unique_snapshot_count"] == 6
            and metric["complete_snapshot_count"] == 6,
            f"Invalid window structure: {run_id}/{junction}/{window_id}",
        )

        unique_key = (run_id, junction, window_id)

        require(
            unique_key not in unique_keys,
            f"Duplicate window: {unique_key}",
        )

        unique_keys.add(unique_key)

        identity = (scenario, seed)

        if run_id in run_identities:
            require(
                run_identities[run_id] == identity,
                f"Inconsistent run identity: {run_id}",
            )
        else:
            run_identities[run_id] = identity

        scenario_seed_runs[identity].add(run_id)

        groups[(scenario, seed, junction)].append(metric)

        seed_counts[seed] += 1

    expected_groups = {
        (scenario, seed, junction)
        for scenario in EXPECTED_SCENARIOS
        for seed in EXPECTED_SEEDS
        for junction in EXPECTED_JUNCTIONS
    }

    require(
        set(groups) == expected_groups,
        "Missing or unexpected validation groups",
    )

    require(
        len(run_identities) == 10,
        "Unexpected validation run count",
    )

    require(
        len(scenario_seed_runs) == 10
        and all(
            len(run_ids) == 1
            for run_ids in scenario_seed_runs.values()
        ),
        "Multiple runs detected for a scenario-seed pair",
    )

    for key, group in groups.items():
        require(
            len(group) == WINDOWS_PER_GROUP,
            f"Invalid group size: {key}",
        )

        require(
            {metric["window_id"] for metric in group}
            == set(range(1, WINDOWS_PER_GROUP + 1)),
            f"Missing window in group: {key}",
        )

        require(
            len({metric["run_id"] for metric in group}) == 1,
            f"Mixed runs in group: {key}",
        )

    require(
        seed_counts == {43: 1800, 44: 1800},
        "Unexpected seed window counts",
    )

    print("\n========== VALIDATION DATA ==========")
    print("Total windows:", len(metrics))
    print("Unique runs:", len(run_identities))
    print("Groups:", len(groups))
    print("Windows per group:", WINDOWS_PER_GROUP)
    print("Seed counts:", dict(sorted(seed_counts.items())))
    print("Duplicate windows: 0")
    print("Missing windows: 0")
    print("Data integrity: PASSED")

    return groups


def combine_levels(junction_level, approach_level):
    if junction_level == "high" and approach_level == "high":
        return "high"

    if junction_level == "low" and approach_level == "low":
        return "low"

    return "medium"


def analyze_group(metrics, config):
    levels = {
        scope: {}
        for scope in SCOPES
    }

    combinations = Counter()
    agreement_count = 0

    for metric in sorted(
        metrics,
        key=lambda item: item["window_id"],
    ):
        result = classify_traffic_density(metric, config)

        require(
            result["valid"],
            f"Invalid density result: {result}",
        )

        junction_level = result["junction_density_level"]
        approach_level = result["approach_density_level"]

        require(
            junction_level in LEVELS
            and approach_level in LEVELS,
            "Unexpected density level",
        )

        window_id = metric["window_id"]

        combined_level = combine_levels(
            junction_level,
            approach_level,
        )

        levels["junction"][window_id] = junction_level
        levels["approach"][window_id] = approach_level
        levels["both_high"][window_id] = combined_level

        combinations[
            f"{junction_level}/{approach_level}"
        ] += 1

        if junction_level == approach_level:
            agreement_count += 1

    required_streak = config["control"][
        "consecutive_high_windows"
    ]

    window_size = config["metrics"]["window_size_s"]

    summaries = {
        scope: summarize_density(
            levels[scope],
            required_streak,
            window_size,
        )
        for scope in SCOPES
    }

    return {
        "run_id": metrics[0]["run_id"],
        "windows": len(metrics),
        "summaries": summaries,
        "agreement_count": agreement_count,
        "agreement_pct": round(
            agreement_count / len(metrics) * 100,
            2,
        ),
        "combinations": dict(sorted(combinations.items())),
    }


def analyze_validation(groups, config):
    results = []

    total_counts = {
        scope: Counter()
        for scope in SCOPES
    }

    seed_counts = {
        seed: {
            scope: Counter()
            for scope in SCOPES
        }
        for seed in EXPECTED_SEEDS
    }

    total_agreement = 0
    total_combinations = Counter()

    print("\n========== GROUP CLASSIFICATION ==========")

    for (scenario, seed, junction), metrics in sorted(
        groups.items()
    ):
        result = analyze_group(metrics, config)

        result["scenario_id"] = scenario
        result["seed"] = seed
        result["junction_id"] = junction

        results.append(result)

        total_agreement += result["agreement_count"]

        total_combinations.update(
            result["combinations"]
        )

        print(f"\n--- {scenario} | Seed {seed} | {junction} ---")

        for scope in SCOPES:
            summary = result["summaries"][scope]

            print(scope.upper(), json.dumps(summary))

            for level in LEVELS:
                total_counts[scope][level] += summary[level]

                seed_counts[seed][scope][level] += summary[level]

        print(
            "Agreement:",
            f'{result["agreement_pct"]:.2f}%',
        )

        print(
            "Level combinations:",
            json.dumps(result["combinations"]),
        )

    totals = {}

    print("\n========== TOTAL DENSITY COUNTS ==========")

    for scope in SCOPES:
        require(
            sum(total_counts[scope].values()) == EXPECTED_WINDOWS,
            f"Classification count mismatch: {scope}",
        )

        totals[scope] = {}

        print(f"\n--- {scope.upper()} ---")

        for level in LEVELS:
            count = total_counts[scope][level]
            percentage = round(
                count / EXPECTED_WINDOWS * 100,
                2,
            )

            totals[scope][level] = {
                "count": count,
                "percentage": percentage,
            }

            print(f"{level}: {count} ({percentage:.2f}%)")

    require(
        sum(total_combinations.values()) == EXPECTED_WINDOWS,
        "Level combination count mismatch",
    )

    agreement_pct = round(
        total_agreement / EXPECTED_WINDOWS * 100,
        2,
    )

    print("\n========== CLASSIFICATION AGREEMENT ==========")

    print(
        "Total agreement:",
        f"{total_agreement}/{EXPECTED_WINDOWS}",
        f"({agreement_pct:.2f}%)",
    )

    print(
        "Total combinations:",
        json.dumps(dict(sorted(total_combinations.items()))),
    )

    print("\n========== SEED DISTRIBUTIONS ==========")

    for seed in sorted(EXPECTED_SEEDS):
        print(f"\n--- Seed {seed} ---")

        for scope in SCOPES:
            require(
                sum(seed_counts[seed][scope].values()) == 1800,
                f"Seed classification count mismatch: {seed}/{scope}",
            )

            print(
                scope.upper(),
                json.dumps({
                    level: seed_counts[seed][scope][level]
                    for level in LEVELS
                }),
            )

    return {
        "groups": results,
        "totals": totals,
        "seed_counts": seed_counts,
        "agreement_count": total_agreement,
        "agreement_pct": agreement_pct,
        "combinations": dict(sorted(total_combinations.items())),
    }


def evaluate_behavior(results):
    lookup = {
        (
            result["scenario_id"],
            result["seed"],
            result["junction_id"],
        ): result
        for result in results
    }

    checks = []

    print("\n========== BEHAVIORAL VALIDATION ==========")

    for seed in sorted(EXPECTED_SEEDS):
        for junction in sorted(EXPECTED_JUNCTIONS):
            summary = lookup[
                ("S1", seed, junction)
            ]["summaries"]["both_high"]

            checks.append({
                "scenario": "S1",
                "seed": seed,
                "junction": junction,
                "check": "no_persistent_high",
                "passed": summary["first_trigger_window"] is None,
                "trigger_time_s": summary["first_trigger_time_s"],
            })

        for scenario, junction in (
            ("S2", "K1"),
            ("S3", "K2"),
        ):
            summary = lookup[
                (scenario, seed, junction)
            ]["summaries"]["both_high"]

            checks.append({
                "scenario": scenario,
                "seed": seed,
                "junction": junction,
                "check": "persistent_high_detected",
                "passed": summary["first_trigger_window"] is not None,
                "trigger_time_s": summary["first_trigger_time_s"],
            })

    for check in checks:
        print(json.dumps(check))

    passed = sum(
        check["passed"]
        for check in checks
    )

    print(
        "\nBehavioral checks:",
        f"{passed}/{len(checks)}",
    )

    print(
        "Behavioral result:",
        "PASSED" if passed == len(checks) else "REVIEW REQUIRED",
    )

    return checks


def print_seed_comparison(results):
    lookup = {
        (
            result["scenario_id"],
            result["seed"],
            result["junction_id"],
        ): result
        for result in results
    }

    print("\n========== SEED COMPARISON ==========")

    for scenario in sorted(EXPECTED_SCENARIOS):
        for junction in sorted(EXPECTED_JUNCTIONS):
            print(f"\n--- {scenario} | {junction} ---")

            for scope in SCOPES:
                seed43 = lookup[
                    (scenario, 43, junction)
                ]["summaries"][scope]

                seed44 = lookup[
                    (scenario, 44, junction)
                ]["summaries"][scope]

                print(
                    scope.upper(),
                    f'High windows: {seed43["high"]} / {seed44["high"]}',
                    f'Medium windows: {seed43["medium"]} / {seed44["medium"]}',
                    f'Longest streak: '
                    f'{seed43["longest_high_streak"]} / '
                    f'{seed44["longest_high_streak"]}',
                    f'Trigger time_s: '
                    f'{seed43["first_trigger_time_s"]} / '
                    f'{seed44["first_trigger_time_s"]}',
                )


def main():
    require(
        not OUTPUT_PATH.exists(),
        "Validation report already exists; preserve the original report",
    )

    config = verify_frozen_config()

    metrics = read_metrics()

    groups = validate_and_group(metrics)

    analysis = analyze_validation(groups, config)

    checks = evaluate_behavior(analysis["groups"])

    print_seed_comparison(analysis["groups"])

    verify_frozen_config()

    report = {
        "config_sha256": EXPECTED_CONFIG_HASH,
        "calibration_seed": 42,
        "validation_seeds": sorted(EXPECTED_SEEDS),
        "total_windows": len(metrics),
        "total_groups": len(groups),
        "control_policy": "BOTH_HIGH",
        "control_commands_generated": 0,
        "data_integrity_passed": True,
        "behavioral_checks": checks,
        "behavioral_checks_passed": all(
            check["passed"]
            for check in checks
        ),
        "analysis": analysis,
    }

    with OUTPUT_PATH.open("x", encoding="utf-8") as file:
        json.dump(
            report,
            file,
            indent=4,
            ensure_ascii=False,
        )

    print("\nReport saved:", OUTPUT_PATH)

    print("\nALL VALIDATION INTEGRITY CHECKS PASSED")

    print("INDEPENDENT VALIDATION COMPLETED")


if __name__ == "__main__":
    main()