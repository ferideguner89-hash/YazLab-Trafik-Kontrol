import json
import sys
import time

from pathlib import Path
from uuid import uuid4

from confluent_kafka import Producer, Consumer

from .decision_engine_test import DecisionEngineTest


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def main():
    config_path = Path(sys.argv[1])

    config = json.loads(
        config_path.read_text(encoding="utf-8-sig")
    )

    kafka = config["kafka"]
    run_id = config["control"]["active_run_id"]

    require(
        kafka["input_topic"] == "test.decision.metrics"
        and kafka["command_topic"] == "test.decision.commands"
        and kafka["event_topic"] == "test.decision.events",
        "Integration test requires isolated test topics",
    )

    fixture = DecisionEngineTest()
    fixture.setUp()
    fixture.config = config
    fixture.run_id = run_id

    producer = Producer({
        "bootstrap.servers": "localhost:9092",
        "enable.idempotence": True,
        "acks": "all",
        "delivery.timeout.ms": 10000,
    })

    consumer = Consumer({
        "bootstrap.servers": "localhost:9092",
        "group.id": f"decision-integration-{uuid4()}",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })

    consumer.subscribe([kafka["command_topic"]])

    def publish(topic, payload):
        errors = []

        def delivered(error, message):
            if error is not None:
                errors.append(str(error))

        key = (
            f'{payload["run_id"]}|'
            f'{payload["junction_id"]}'
        )

        producer.produce(
            topic,
            key=key.encode("utf-8"),
            value=json.dumps(
                payload,
                allow_nan=False,
            ).encode("utf-8"),
            on_delivery=delivered,
        )

        require(
            producer.flush(15) == 0,
            "Kafka delivery timeout",
        )

        require(not errors, f"Kafka delivery failed: {errors}")

    def receive_command(timeout):
        deadline = time.monotonic() + timeout

        while time.monotonic() < deadline:
            message = consumer.poll(0.5)

            if message is None:
                continue

            if message.error():
                raise RuntimeError(str(message.error()))

            command = json.loads(
                message.value().decode("utf-8")
            )

            if command.get("run_id") != run_id:
                continue

            require(
                message.key() == f"{run_id}|K1".encode(),
                "Incorrect command Kafka key",
            )

            return command

        return None

    try:
        print("TEST RUN:", run_id)

        for window in (1, 2):
            metric = fixture.metric(window)

            publish(kafka["input_topic"], metric)

            print(f"HIGH WINDOW {window} PUBLISHED")

            require(
                receive_command(5) is None,
                f"Premature command at window {window}",
            )

            print(f"PASS: No command at window {window}")

        publish(
            kafka["input_topic"],
            fixture.metric(3),
        )

        command = receive_command(30)

        require(command is not None, "No command received")

        require(
            command["target_plan_id"]
            == config["control"]["junctions"]["K1"][
                "alternative_plan_id"
            ],
            "Incorrect alternative plan",
        )

        require(
            command["command_seq"] == 1,
            "Incorrect command sequence",
        )

        require(
            command["source_simulation_time"] == 90,
            "Incorrect source simulation time",
        )

        require(
            command["valid_until_simulation_time"] == 210,
            "Incorrect command validity",
        )

        require(
            command["reason"] == "sustained_high_main_road",
            "Incorrect decision reason",
        )

        print("PASS: Alternative command received")
        print(json.dumps(command, indent=2))

        output = config_path.parent / "first_command.json"

        output.write_text(
            json.dumps(command, indent=2),
            encoding="utf-8",
        )

        print("COMMAND SAVED:", output)
        print("FIRST KAFKA DECISION TEST PASSED")

    finally:
        consumer.close()


if __name__ == "__main__":
    main()
