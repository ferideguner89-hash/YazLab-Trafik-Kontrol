import argparse
import json
import math

from collections import Counter
from pathlib import Path


REL_TOL = 1e-12
ABS_TOL = 1e-12


KEY_FIELDS = (
    "run_id",
    "scenario_id",
    "seed",
    "control_mode",
    "junction_id",
    "window_id",
)


DATASETS = {
    "calibration_metrics": 1080,
    "validation_metrics": 3600,
}


MAX_DISPLAYED_DIFFERENCES = 20


def require(condition, message):
    if not condition:
        raise ValueError(message)


def reject_nonfinite_constant(value):
    raise ValueError(
        f"Invalid JSON numeric constant: {value}"
    )


def unique_json_object(pairs):
    result = {}

    for key, value in pairs:
        require(
            key not in result,
            f"Duplicate JSON field: {key}",
        )

        result[key] = value

    return result


def make_key(record):
    for field in KEY_FIELDS:
        require(
            field in record,
            f"Missing key field: {field}",
        )

        require(
            record[field] is not None,
            f"Null key field: {field}",
        )

    return tuple(
        record[field]
        for field in KEY_FIELDS
    )


def validate_record(record, location):
    require(
        isinstance(record, dict),
        f"Invalid record: {location}",
    )

    for field, value in record.items():
        require(
            value is None
            or type(value) in (
                str,
                int,
                float,
                bool,
            ),
            f"Unexpected field type: "
            f"{location}, {field}",
        )

        if type(value) is float:
            require(
                math.isfinite(value),
                f"Non-finite value: "
                f"{location}, {field}",
            )


def load_dataset(
    root,
    dataset_name,
    expected_count,
):
    dataset_path = root / dataset_name

    require(
        dataset_path.is_dir(),
        f"Dataset directory not found: "
        f"{dataset_path}",
    )

    files = sorted(
        dataset_path.glob("part-*.json")
    )

    require(
        bool(files),
        f"No JSON metric files: "
        f"{dataset_path}",
    )

    records = {}

    for path in files:
        with path.open(
            "r",
            encoding="utf-8-sig",
        ) as file:
            for line_number, line in enumerate(
                file,
                start=1,
            ):
                location = (
                    f"{path}:{line_number}"
                )

                require(
                    bool(line.strip()),
                    f"Empty JSON line: {location}",
                )

                record = json.loads(
                    line,
                    parse_constant=(
                        reject_nonfinite_constant
                    ),
                    object_pairs_hook=(
                        unique_json_object
                    ),
                )

                validate_record(
                    record,
                    location,
                )

                key = make_key(record)

                require(
                    key not in records,
                    f"Duplicate metric key: "
                    f"{key}",
                )

                records[key] = record

    require(
        len(records) == expected_count,
        f"Unexpected record count in "
        f"{dataset_path}: "
        f"{len(records)} != {expected_count}",
    )

    return records


def compare_dataset(
    reference,
    candidate,
    dataset_name,
):
    reference_keys = set(reference)
    candidate_keys = set(candidate)

    missing_keys = (
        reference_keys - candidate_keys
    )

    extra_keys = (
        candidate_keys - reference_keys
    )

    common_keys = (
        reference_keys & candidate_keys
    )

    mismatches = []
    tolerated_differences = []

    mismatch_fields = Counter()
    tolerated_fields = Counter()

    compared_fields = 0
    exact_fields = 0
    tolerated_fields_count = 0

    max_absolute_difference = 0.0
    max_relative_difference = 0.0

    for key in sorted(
        common_keys,
        key=repr,
    ):
        old_record = reference[key]
        new_record = candidate[key]

        old_fields = set(old_record)
        new_fields = set(new_record)

        expected_utc_extension = (
            new_fields - old_fields == {"source_produced_at_utc"}
            and not (old_fields - new_fields)
            and new_record["source_produced_at_utc"] is None
        )

        if old_fields != new_fields and not expected_utc_extension:
            mismatches.append(
                (
                    key,
                    "__schema__",
                    sorted(old_fields - new_fields),
                    sorted(new_fields - old_fields),
                )
            )

            mismatch_fields[
                "__schema__"
            ] += 1

        for field in sorted(
            old_fields & new_fields
        ):
            old_value = old_record[field]
            new_value = new_record[field]

            compared_fields += 1

            # Prevent True == 1 and
            # integer/float type changes.
            if type(old_value) is not type(
                new_value
            ):
                mismatches.append(
                    (
                        key,
                        field,
                        old_value,
                        new_value,
                    )
                )

                mismatch_fields[field] += 1
                continue

            if old_value == new_value:
                exact_fields += 1
                continue

            if type(old_value) is float:
                absolute_difference = abs(
                    old_value - new_value
                )

                scale = max(
                    abs(old_value),
                    abs(new_value),
                )

                relative_difference = (
                    absolute_difference / scale
                    if scale > 0
                    else 0.0
                )

                max_absolute_difference = max(
                    max_absolute_difference,
                    absolute_difference,
                )

                max_relative_difference = max(
                    max_relative_difference,
                    relative_difference,
                )

                if math.isclose(
                    old_value,
                    new_value,
                    rel_tol=REL_TOL,
                    abs_tol=ABS_TOL,
                ):
                    tolerated_fields_count += 1

                    tolerated_fields[field] += 1

                    tolerated_differences.append(
                        (
                            key,
                            field,
                            old_value,
                            new_value,
                            absolute_difference,
                        )
                    )

                    continue

            mismatches.append(
                (
                    key,
                    field,
                    old_value,
                    new_value,
                )
            )

            mismatch_fields[field] += 1

    print(
        f"\n========== "
        f"{dataset_name.upper()} "
        f"=========="
    )

    print(
        "Reference records:",
        len(reference),
    )

    print(
        "Candidate records:",
        len(candidate),
    )

    print(
        "Matched record keys:",
        len(common_keys),
    )

    print(
        "Missing record keys:",
        len(missing_keys),
    )

    print(
        "Extra record keys:",
        len(extra_keys),
    )

    print(
        "Compared fields:",
        compared_fields,
    )

    print(
        "Exactly equal fields:",
        exact_fields,
    )

    print(
        "Tolerated numeric differences:",
        tolerated_fields_count,
    )

    print(
        "Unexpected mismatches:",
        len(mismatches),
    )

    print(
        "Maximum absolute difference:",
        max_absolute_difference,
    )

    print(
        "Maximum relative difference:",
        max_relative_difference,
    )

    if missing_keys:
        print("\nMissing keys:")

        for key in sorted(
            missing_keys,
            key=repr,
        )[:MAX_DISPLAYED_DIFFERENCES]:
            print(key)

    if extra_keys:
        print("\nExtra keys:")

        for key in sorted(
            extra_keys,
            key=repr,
        )[:MAX_DISPLAYED_DIFFERENCES]:
            print(key)

    if tolerated_differences:
        print(
            "\nTolerated differences by field:"
        )

        for field, count in sorted(
            tolerated_fields.items()
        ):
            print(
                f"  {field}: {count}"
            )

        print(
            "\nTolerated difference examples:"
        )

        for (
            key,
            field,
            old_value,
            new_value,
            difference,
        ) in tolerated_differences[
            :MAX_DISPLAYED_DIFFERENCES
        ]:
            print(
                f"  key={key}, "
                f"field={field}, "
                f"old={old_value!r}, "
                f"new={new_value!r}, "
                f"abs_diff={difference}"
            )

    if mismatches:
        print(
            "\nUnexpected mismatches by field:"
        )

        for field, count in sorted(
            mismatch_fields.items()
        ):
            print(
                f"  {field}: {count}"
            )

        print(
            "\nUnexpected mismatch examples:"
        )

        for (
            key,
            field,
            old_value,
            new_value,
        ) in mismatches[
            :MAX_DISPLAYED_DIFFERENCES
        ]:
            print(
                f"  key={key}, "
                f"field={field}, "
                f"old={old_value!r}, "
                f"new={new_value!r}"
            )

    passed = (
        not missing_keys
        and not extra_keys
        and not mismatches
    )

    print(
        "Dataset result:",
        "PASSED" if passed else "FAILED",
    )

    return {
        "passed": passed,
        "matched_records": len(common_keys),
        "compared_fields": compared_fields,
        "exact_fields": exact_fields,
        "tolerated_fields": (
            tolerated_fields_count
        ),
        "mismatches": len(mismatches),
        "missing_keys": len(missing_keys),
        "extra_keys": len(extra_keys),
    }


def main():
    parser = argparse.ArgumentParser(
        description=(
            "Compare reference and candidate "
            "Spark calibration metrics."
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
        "Relative tolerance:",
        REL_TOL,
    )

    print(
        "Absolute tolerance:",
        ABS_TOL,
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

        result = compare_dataset(
            reference,
            candidate,
            dataset_name,
        )

        results.append(result)

    print(
        "\n========== REGRESSION SUMMARY =========="
    )

    for field in (
        "matched_records",
        "compared_fields",
        "exact_fields",
        "tolerated_fields",
        "mismatches",
        "missing_keys",
        "extra_keys",
    ):
        total = sum(
            result[field]
            for result in results
        )

        print(
            f"{field}: {total}"
        )

    require(
        all(
            result["passed"]
            for result in results
        ),
        "METRICS REGRESSION FAILED",
    )

    print(
        "\nALL METRICS REGRESSION CHECKS PASSED"
    )


if __name__ == "__main__":
    main()