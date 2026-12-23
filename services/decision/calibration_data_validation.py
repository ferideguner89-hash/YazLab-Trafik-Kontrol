import json
import math
from collections import Counter
from datetime import datetime
from pathlib import Path


ROOT = Path.home() / "YazLab-Kalibrasyon"

PROJECT_ROOT = Path(__file__).resolve().parents[2]

MEASUREMENT_PATH = (
    PROJECT_ROOT / "config" / "ortak_olcum_tanimi.json"
)

EXPECTED_TIMES = set(range(5, 3601, 5))

EXPECTED_RUNS = {
    ("S1", 43),
    ("S1", 44),
    ("S2", 43),
    ("S2", 44),
    ("S3", 43),
    ("S3", 44),
    ("K3_TEST", 42),
    ("K3_TEST", 43),
    ("K3_TEST", 44),
    ("MEDIUM_TEST", 42),
    ("MEDIUM_TEST", 43),
    ("MEDIUM_TEST", 44),
    ("MULTI_TEST", 42),
}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def valid_number(value):
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(value)
        and value >= 0
    )


def validate_file(path, file_type, measurement):
    entity_field = (
        "lane_id" if file_type == "traffic" else "tls_id"
    )

    measurement_field = (
        "measurement_lanes"
        if file_type == "traffic"
        else "tls_ids"
    )

    expected_keys = {
        (time, junction, entity)
        for time in EXPECTED_TIMES
        for junction, config in measurement.items()
        for entity in config[measurement_field]
    }

    seen = set()
    identity = None
    count = 0
    empty_positive_occupancy = 0

    with path.open("r", encoding="utf-8") as file:
        for line_number, line in enumerate(file, start=1):
            location = f"{path.name}:{line_number}"

            record = json.loads(line)
            count += 1

            current_identity = (
                record["run_id"],
                record["scenario_id"],
                record["seed"],
            )

            if identity is None:
                identity = current_identity

            require(
                current_identity == identity,
                f"{location}: inconsistent run identity",
            )

            require(
                record["schema_version"] == 1,
                f"{location}: invalid schema version",
            )

            require(
                record["control_mode"] == "fixed",
                f"{location}: invalid control mode",
            )

            require(
                record["plan_id"] == "fixed_offset45",
                f"{location}: invalid plan",
            )

            event_time = datetime.fromisoformat(
                record["event_time"].replace("Z", "+00:00")
            )

            require(
                event_time.utcoffset() is not None
                and event_time.utcoffset().total_seconds() == 0,
                f"{location}: event time is not UTC",
            )

            key = (
                record["simulation_time"],
                record["junction_id"],
                record[entity_field],
            )

            require(
                key in expected_keys,
                f"{location}: unexpected measurement key",
            )

            require(
                key not in seen,
                f"{location}: duplicate measurement",
            )

            seen.add(key)

            if file_type == "traffic":
                vehicles = record["vehicle_count"]
                halting = record["halting_count"]

                require(
                    type(vehicles) is int
                    and type(halting) is int
                    and 0 <= halting <= vehicles,
                    f"{location}: invalid vehicle counts",
                )

                for field in [
                    "waiting_time_s",
                    "occupancy_raw_ratio",
                    "occupancy_pct",
                    "lane_length_m",
                    "queue_extent_m",
                ]:
                    require(
                        valid_number(record[field]),
                        f"{location}: invalid {field}",
                    )

                require(
                    record["occupancy_pct"] <= 100,
                    f"{location}: invalid occupancy percentage",
                )

                require(
                    record["lane_length_m"] > 0,
                    f"{location}: invalid lane length",
                )

                require(
                    record["queue_extent_m"]
                    <= record["lane_length_m"] + 0.01,
                    f"{location}: queue exceeds lane length",
                )

                speed = record["mean_speed_mps"]

                require(
                    speed is None or valid_number(speed),
                    f"{location}: invalid speed",
                )

                if (
                    vehicles == 0
                    and record["occupancy_pct"] > 0
                ):
                    empty_positive_occupancy += 1

            else:
                require(
                    type(record["phase_index"]) is int
                    and record["phase_index"] >= 0,
                    f"{location}: invalid phase index",
                )

                require(
                    valid_number(record["remaining_phase_s"]),
                    f"{location}: invalid remaining phase",
                )

                for field in ["program_id", "signal_state"]:
                    require(
                        isinstance(record[field], str)
                        and bool(record[field]),
                        f"{location}: invalid {field}",
                    )

    require(
        seen == expected_keys,
        f"{path.name}: missing measurements",
    )

    return identity, count, empty_positive_occupancy


def main():
    with MEASUREMENT_PATH.open(
        "r", encoding="utf-8"
    ) as file:
        measurement = json.load(file)

    with (
        ROOT / "intersections_s3_measurement.json"
    ).open("r", encoding="utf-8") as file:
        package_measurement = json.load(file)

    require(
        measurement == package_measurement,
        "Measurement configurations differ",
    )

    totals = Counter()
    identities = {
        "traffic": set(),
        "signals": set(),
    }

    occupancy_warnings = 0

    for file_type in ["traffic", "signals"]:
        files = sorted(
            ROOT.rglob(f"*_{file_type}.jsonl")
        )

        require(
            len(files) == 13,
            f"Unexpected {file_type} file count",
        )

        print(f"\n========== {file_type.upper()} ==========")

        for path in files:
            identity, count, warnings = validate_file(
                path,
                file_type,
                measurement,
            )

            require(
                identity not in identities[file_type],
                f"Duplicate run: {identity}",
            )

            identities[file_type].add(identity)
            totals[file_type] += count
            occupancy_warnings += warnings

            run_id, scenario, seed = identity

            print(
                f"PASS | {scenario:<12} "
                f"| seed={seed} | records={count}"
            )

    require(
        identities["traffic"] == identities["signals"],
        "Traffic and signal run identities differ",
    )

    runs = identities["traffic"]

    require(
        len({run_id for run_id, _, _ in runs}) == 13,
        "Run IDs are not unique",
    )

    require(
        {(scenario, seed) for _, scenario, seed in runs}
        == EXPECTED_RUNS,
        "Unexpected scenario-seed combinations",
    )

    require(
        totals["traffic"] == 252720,
        "Unexpected traffic record total",
    )

    require(
        totals["signals"] == 93600,
        "Unexpected signal record total",
    )

    print("\n========== VALIDATION SUMMARY ==========")
    print("Unique runs:", len(runs))
    print("Traffic records:", totals["traffic"])
    print("Signal records:", totals["signals"])
    print("Total records:", sum(totals.values()))
    print(
        "Empty-lane positive occupancy warnings:",
        occupancy_warnings,
    )
    print("ALL CALIBRATION DATA CHECKS PASSED")


if __name__ == "__main__":
    main()