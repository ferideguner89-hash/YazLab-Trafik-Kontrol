import hashlib
import os
import json
import sys
import time

from pathlib import Path
from uuid import uuid4

from confluent_kafka import Consumer, Producer, TopicPartition

from .decision_engine import utc_now
from .decision_engine_test import DecisionEngineTest
from .density import classify_traffic_density


EXPECTED_FIELDS = {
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
    "valid",
    "junction_density_level",
    "approach_density_level",
    "junction_result",
    "approach_result",
    "both_high",
    "both_low",
}


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def main():
    config_path = Path(sys.argv[1])
    mode = sys.argv[2]

    require(
        mode in ("fixed", "adaptive"),
        "Invalid test mode",
    )

    config = json.loads(
        config_path.read_text(encoding="utf-8-sig")
    )

    run_id = config["control"]["active_run_id"]

    require(
        config["control"]["enabled"] == (mode == "adaptive"),
        "Control mode mismatch",
    )

    kafka = config["kafka"]

    producer = Producer({
        "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        "acks": "all",
        "enable.idempotence": True,
    })

    consumer = Consumer({
        "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        "group.id": f"density-verifier-{uuid4()}",
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    })

    density_topic = kafka["density_topic"]
    command_topic = kafka["command_topic"]

    assignments = []

    for topic in (density_topic, command_topic):
        metadata = consumer.list_topics(
            topic=topic,
            timeout=10,
        )

        topic_metadata = metadata.topics[topic]

        require(
            topic_metadata.error is None,
            f"Topic metadata error: {topic}",
        )

        for partition in topic_metadata.partitions:
            tp = TopicPartition(topic, partition)

            _, high = consumer.get_watermark_offsets(
                tp,
                timeout=10,
            )

            assignments.append(
                TopicPartition(topic, partition, high)
            )

    consumer.assign(assignments)

    fixture = DecisionEngineTest()
    fixture.setUp()
    fixture.config = config
    fixture.run_id = run_id

    expected = {}
    received = {}
    commands = []
    delivery_errors = []

    def on_delivery(error, message):
        if error is not None:
            delivery_errors.append(str(error))

    try:
        for window_id in range(1, 4):
            for junction in ("K1", "K2", "K3"):
                metric = fixture.metric(
                    window_id,
                    junction=junction,
                    junction_level="high",
                    approach_level="high",
                    control_mode=mode,
                    metrics_generated_at_utc=utc_now(),
                )

                identity = (
                    f"{run_id}|{junction}|{window_id}"
                )

                metric["metric_id"] = hashlib.sha256(
                    identity.encode("utf-8")
                ).hexdigest()

                expected[metric["metric_id"]] = metric

                producer.produce(
                    kafka["input_topic"],
                    key=f"{run_id}|{junction}".encode(),
                    value=json.dumps(
                        metric,
                        allow_nan=False,
                    ).encode(),
                    on_delivery=on_delivery,
                )

        require(
            producer.flush(15) == 0,
            "Metric delivery timeout",
        )

        require(
            not delivery_errors,
            f"Metric delivery errors: {delivery_errors}",
        )

        print(f"MODE: {mode}")
        print(f"RUN ID: {run_id}")
        print(f"METRICS SENT: {len(expected)}")

        expected_command_count = (
            3 if mode == "adaptive" else 0
        )

        deadline = time.monotonic() + 60
        completed_at = None

        while time.monotonic() < deadline:
            message = consumer.poll(1.0)

            if message is not None:
                require(
                    not message.error(),
                    str(message.error()),
                )

                payload = json.loads(message.value())

                if payload.get("run_id") != run_id:
                    continue

                if message.topic() == density_topic:
                    metric_id = payload["metric_id"]

                    require(
                        metric_id in expected,
                        "Unexpected metric ID",
                    )

                    require(
                        metric_id not in received,
                        "Duplicate density message",
                    )

                    require(
                        set(payload) == EXPECTED_FIELDS,
                        "Density schema mismatch",
                    )

                    metric = expected[metric_id]

                    for field in (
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
                    ):
                        require(
                            payload[field] == metric[field],
                            f"Field mismatch: {field}",
                        )

                    expected_density = (
                        classify_traffic_density(
                            metric,
                            config,
                        )
                    )

                    for field in (
                        "valid",
                        "junction_density_level",
                        "approach_density_level",
                        "junction_result",
                        "approach_result",
                    ):
                        require(
                            payload[field]
                            == expected_density[field],
                            f"Density mismatch: {field}",
                        )

                    require(
                        payload["valid"] is True,
                        "Invalid density result",
                    )

                    require(
                        payload["junction_density_level"]
                        == "high",
                        "Expected high junction density",
                    )

                    require(
                        payload["approach_density_level"]
                        == "high",
                        "Expected high approach density",
                    )

                    require(
                        payload["both_high"] is True,
                        "Expected BOTH_HIGH",
                    )

                    require(
                        payload["both_low"] is False,
                        "Unexpected BOTH_LOW",
                    )

                    expected_key = (
                        f"{run_id}|{metric['junction_id']}"
                    ).encode()

                    require(
                        message.key() == expected_key,
                        "Kafka key mismatch",
                    )

                    received[metric_id] = payload

                    print(
                        "DENSITY OK:",
                        payload["junction_id"],
                        "window=",
                        payload["window_id"],
                        "fields=",
                        len(payload),
                    )

                elif message.topic() == command_topic:
                    commands.append(payload)

                    require(
                        mode == "adaptive",
                        "Unexpected command in fixed mode",
                    )

                    require(
                        payload["junction_id"] in ("K1", "K2", "K3"),
                        "Unexpected junction command",
                    )

                    require(
                        len(commands) <= expected_command_count,
                        "Too many commands",
                    )

            if (
                len(received) == len(expected)
                and len(commands) == expected_command_count
            ):
                if completed_at is None:
                    completed_at = time.monotonic()

                if time.monotonic() - completed_at >= 10:
                    break

        require(
            len(received) == 9,
            f"Expected 9 density messages, got {len(received)}",
        )

        require(
            len(commands) == expected_command_count,
            f"Unexpected command count: {len(commands)}",
        )

        if mode == "adaptive":
            expected_plans = {
                "K1": "k1_ana_yol_aday10",
                "K2": "k2_yan_yol_aday10",
                "K3": "k3_yan_yol_aday10",
            }

            require(
                {c["junction_id"] for c in commands}
                == set(expected_plans),
                "Missing or duplicate junction command",
            )

            for command in commands:
                require(
                    command["target_plan_id"]
                    == expected_plans[command["junction_id"]],
                    "Incorrect target plan",
                )

                require(
                    command["command_seq"] == 1,
                    "Incorrect command sequence",
                )

                require(
                    command["source_simulation_time"] == 90,
                    "Incorrect command simulation time",
                )

        output_dir = config_path.parent

        density_path = (
            output_dir / f"{mode}_density_results.jsonl"
        )

        density_path.write_text(
            "".join(
                json.dumps(row, ensure_ascii=False) + "\n"
                for row in received.values()
            ),
            encoding="utf-8",
        )

        commands_path = (
            output_dir / f"{mode}_commands.json"
        )

        commands_path.write_text(
            json.dumps(commands, indent=2),
            encoding="utf-8",
        )

        print(f"DENSITY MESSAGES: {len(received)}")
        print(f"CONTROL COMMANDS: {len(commands)}")
        print("SCHEMA VALIDATION: PASS")
        print("UTC FIELD VALIDATION: PASS")
        print("KAFKA KEY VALIDATION: PASS")
        print("DENSITY CLASSIFICATION: PASS")
        print(f"{mode.upper()} INTEGRATION TEST: PASS")

    finally:
        consumer.close()


if __name__ == "__main__":
    main()
