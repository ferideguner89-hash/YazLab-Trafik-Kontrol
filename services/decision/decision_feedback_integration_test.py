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
        "Integration test requires isolated topics",
    )

    first_command = json.loads(
        (config_path.parent / "first_command.json")
        .read_text(encoding="utf-8")
    )

    require(
        first_command["run_id"] == run_id,
        "First command belongs to another run",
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
        "group.id": f"decision-feedback-{uuid4()}",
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

        require(
            not errors,
            f"Kafka delivery failed: {errors}",
        )

    def receive_new_command(timeout):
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

            if (
                command["command_id"]
                == first_command["command_id"]
            ):
                continue

            require(
                message.key() == f"{run_id}|K1".encode(),
                "Incorrect command Kafka key",
            )

            return command

        return None

    try:
        print("TEST RUN:", run_id)

        accepted = fixture.event(
            first_command,
            status="accepted",
        )

        publish(kafka["event_topic"], accepted)

        print("ACCEPTED EVENT PUBLISHED")

        time.sleep(3)

        applied = fixture.event(first_command)

        publish(kafka["event_topic"], applied)

        print("APPLIED EVENT PUBLISHED AT 100s")

        time.sleep(3)

        alternative_plan = first_command["target_plan_id"]

        for window in range(4, 10):
            metric = fixture.metric(
                window,
                junction_level="low",
                approach_level="low",
                plan=alternative_plan,
            )

            publish(kafka["input_topic"], metric)

            require(
                receive_new_command(3) is None,
                f"Premature return command at window {window}",
            )

            print(
                f"PASS: No return command at "
                f"{window * 30}s"
            )

        metric = fixture.metric(
            10,
            junction_level="low",
            approach_level="low",
            plan=alternative_plan,
        )

        publish(kafka["input_topic"], metric)

        command = receive_new_command(30)

        require(
            command is not None,
            "Return command not received",
        )

        require(
            command["target_plan_id"]
            == config["control"]["default_plan_id"],
            "Incorrect return plan",
        )

        require(
            command["command_seq"] == 2,
            "Incorrect return command sequence",
        )

        require(
            command["source_simulation_time"] == 300,
            "Incorrect return source time",
        )

        require(
            command["valid_until_simulation_time"] == 420,
            "Incorrect return validity",
        )

        require(
            command["reason"] == "sustained_low_traffic",
            "Incorrect return reason",
        )

        print("PASS: Return command received")
        print(json.dumps(command, indent=2))

        return_applied = fixture.event(
            command,
            previous_plan_id=alternative_plan,
            active_plan_id=config["control"]["default_plan_id"],
            received_simulation_time=305,
            applied_simulation_time=310,
        )

        publish(kafka["event_topic"], return_applied)

        print("RETURN APPLIED EVENT PUBLISHED AT 310s")

        time.sleep(3)

        publish(
            kafka["input_topic"],
            fixture.metric(
                11,
                junction_level="low",
                approach_level="low",
            ),
        )

        require(
            receive_new_command(5) is None,
            "Unexpected extra command",
        )

        output = config_path.parent / "return_command.json"

        output.write_text(
            json.dumps(command, indent=2),
            encoding="utf-8",
        )

        print("PASS: No unexpected extra command")
        print("FEEDBACK KAFKA TEST PASSED")

    finally:
        consumer.close()


if __name__ == "__main__":
    main()
