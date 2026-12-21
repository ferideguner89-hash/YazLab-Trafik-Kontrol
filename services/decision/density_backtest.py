import json
import os
import time
from collections import Counter, defaultdict
from uuid import uuid4

from confluent_kafka import Consumer, TopicPartition

from services.decision.density import (
    load_config,
    classify_density,
)

from services.decision.calibration_analysis import (
    analyze_density as analyze_dual_density,
)

REFERENCE_RUN_IDS = {
    "5a191c4d-3e6f-4171-9768-c375f174621a",
    "8c2003da-dd8b-4e95-a7e0-25adfddc25e2",
    "c6c4859c-ae56-4708-8d61-de46dc49a91a",
}


def read_reference_metrics(config):
    topic = config["kafka"]["input_topic"]
    schema_version = config["metrics"]["schema_version"]

    consumer = Consumer({
        "bootstrap.servers": os.getenv(
            "KAFKA_BOOTSTRAP_SERVERS",
            config["kafka"]["bootstrap_servers"],
        ),
        "group.id": f"density-backtest-{uuid4()}",
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    })

    metrics = {}
    duplicates = 0
    total_records = 0

    try:
        metadata = consumer.list_topics(
            topic=topic,
            timeout=10,
        )

        topic_metadata = metadata.topics[topic]

        if topic_metadata.error is not None:
            raise RuntimeError(topic_metadata.error)

        partitions = sorted(topic_metadata.partitions)

        assignments = []
        end_offsets = {}
        positions = {}

        for partition in partitions:
            tp = TopicPartition(topic, partition)

            low, high = consumer.get_watermark_offsets(
                tp,
                timeout=10,
            )

            assignments.append(
                TopicPartition(topic, partition, low)
            )

            end_offsets[partition] = high
            positions[partition] = low

        consumer.assign(assignments)

        last_progress = time.monotonic()

        while any(
            positions[p] < end_offsets[p]
            for p in partitions
        ):
            message = consumer.poll(1.0)

            if message is None:
                if time.monotonic() - last_progress > 30:
                    raise TimeoutError(
                        "Kafka reference read timed out"
                    )

                continue

            if message.error():
                raise RuntimeError(message.error())

            partition = message.partition()
            offset = message.offset()

            positions[partition] = max(
                positions[partition],
                offset + 1,
            )

            last_progress = time.monotonic()

            if offset >= end_offsets[partition]:
                continue

            total_records += 1

            metric = json.loads(
                message.value().decode("utf-8")
            )

            if metric.get("schema_version") != schema_version:
                continue

            if metric.get("run_id") not in REFERENCE_RUN_IDS:
                continue

            metric_id = metric["metric_id"]

            if metric_id in metrics:
                duplicates += 1
                continue

            metrics[metric_id] = metric

    finally:
        consumer.close()

    print("========== KAFKA READ ==========")
    print("Total Kafka records:", total_records)
    print("Reference v2 metrics:", len(metrics))
    print("Duplicate reference metrics:", duplicates)

    return list(metrics.values())


def analyze_density(metrics, config):
    groups = defaultdict(list)
    invalid_count = 0

    for metric in metrics:
        result = classify_density(metric, config)

        if not result["valid"]:
            invalid_count += 1

        key = (
            metric["run_id"],
            metric["scenario_id"],
            metric["junction_id"],
        )

        groups[key].append((metric, result))

    print("\n========== CLASSIFICATION VALIDATION ==========")
    print("Total reference windows:", len(metrics))
    print("Invalid windows:", invalid_count)
    print("Scenario-junction groups:", len(groups))

    assert len(metrics) == 1080
    assert invalid_count == 0
    assert len(groups) == 9

    required_high = config["control"][
        "consecutive_high_windows"
    ]

    window_size = config["metrics"]["window_size_s"]

    print("\n========== DENSITY DISTRIBUTION ==========")

    header = (
        f"{'Scenario':<10}"
        f"{'Junction':<10}"
        f"{'Total':>7}"
        f"{'Low':>7}"
        f"{'Medium':>9}"
        f"{'High':>7}"
        f"{'High %':>10}"
    )

    print(header)
    print("-" * len(header))

    sequence_results = []

    for key in sorted(
        groups,
        key=lambda item: (item[1], item[2], item[0]),
    ):
        _, scenario_id, junction_id = key

        windows = sorted(
            groups[key],
            key=lambda item: item[0]["window_id"],
        )

        assert len(windows) == 120

        window_ids = [
            metric["window_id"]
            for metric, _ in windows
        ]

        assert window_ids == list(range(1, 121))

        counts = Counter(
            result["density_level"]
            for _, result in windows
        )

        total = len(windows)
        high_pct = 100.0 * counts["high"] / total

        print(
            f"{scenario_id:<10}"
            f"{junction_id:<10}"
            f"{total:>7}"
            f"{counts['low']:>7}"
            f"{counts['medium']:>9}"
            f"{counts['high']:>7}"
            f"{high_pct:>9.2f}%"
        )

        streak = 0
        longest_streak = 0
        previous_window = None

        first_high_window = None
        first_trigger_window = None
        first_trigger_time = None

        for metric, result in windows:
            window_id = metric["window_id"]

            if previous_window is not None:
                if window_id != previous_window + 1:
                    streak = 0

            if result["density_level"] == "high":
                streak += 1

                if first_high_window is None:
                    first_high_window = window_id

                longest_streak = max(
                    longest_streak,
                    streak,
                )

                if (
                    streak >= required_high
                    and first_trigger_window is None
                ):
                    first_trigger_window = window_id
                    first_trigger_time = metric["window_end_s"]

            else:
                streak = 0

            previous_window = window_id

        sequence_results.append({
            "scenario_id": scenario_id,
            "junction_id": junction_id,
            "first_high_window": first_high_window,
            "longest_high_streak": longest_streak,
            "longest_high_duration_s": (
                longest_streak * window_size
            ),
            "first_trigger_window": first_trigger_window,
            "first_trigger_time_s": first_trigger_time,
        })

    print("\n========== CONSECUTIVE HIGH WINDOWS ==========")

    for result in sequence_results:
        print(json.dumps(result, ensure_ascii=False))

    print("\nALL REFERENCE DATA CHECKS PASSED")
    print("DENSITY BACKTEST COMPLETED")

def analyze_reference_dual_density(metrics, config):
    groups = defaultdict(list)

    if len(metrics) != 1080:
        raise ValueError("Unexpected reference window count")

    if {metric["seed"] for metric in metrics} != {42}:
        raise ValueError("Unexpected reference seed")

    if {metric["scenario_id"] for metric in metrics} != {
        "S1", "S2", "S3"
    }:
        raise ValueError("Unexpected reference scenarios")

    if not all(
        metric["schema_version"] == 2
        and metric["window_complete"] is True
        and metric["control_mode"] == "fixed"
        for metric in metrics
    ):
        raise ValueError("Invalid reference metrics")

    for metric in metrics:
        key = (
            metric["scenario_id"],
            metric["junction_id"],
        )

        groups[key].append(metric)

    expected_groups = {
        (scenario, junction)
        for scenario in ("S1", "S2", "S3")
        for junction in ("K1", "K2", "K3")
    }

    if set(groups) != expected_groups:
        raise ValueError("Unexpected reference groups")

    for key, group in groups.items():
        if len(group) != 120:
            raise ValueError(
                f"Unexpected group size: {key}"
            )

        if {
            metric["window_id"]
            for metric in group
        } != set(range(1, 121)):
            raise ValueError(
                f"Invalid window sequence: {key}"
            )

        if len({
            metric["run_id"]
            for metric in group
        }) != 1:
            raise ValueError(
                f"Multiple runs in group: {key}"
            )

    print("\n========== REFERENCE CALIBRATION DATA ==========")
    print("Total windows:", len(metrics))
    print("Groups:", len(groups))
    print("Seed: 42")
    print("Validation data accessed: No")

    analyze_dual_density(groups, config)

    print("\nREFERENCE DUAL DENSITY ANALYSIS COMPLETED")
def main():
    config = load_config()

    metrics = read_reference_metrics(config)

    analyze_density(metrics, config)

    analyze_reference_dual_density(metrics, config)


if __name__ == "__main__":
    main()