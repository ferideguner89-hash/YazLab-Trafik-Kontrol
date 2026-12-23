import json
import logging
import os
import signal

from copy import deepcopy

from confluent_kafka import Consumer, Producer, KafkaError

from .density import load_config
from .decision_engine import DecisionEngine, canonical_uuid
from .run_guard import claim_active_run
from .density_message import build_density_message


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger("traffic-decision")


def load_runtime_config():
    config = deepcopy(load_config())

    kafka = config["kafka"]
    control = config["control"]

    kafka["density_topic"] = os.getenv(
        "DECISION_DENSITY_TOPIC",
        kafka.get("density_topic", "traffic.density"),
    )

    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS")

    if bootstrap:
        kafka["bootstrap_servers"] = bootstrap

    consumer_group = os.getenv("DECISION_CONSUMER_GROUP")

    if consumer_group:
        kafka["consumer_group"] = consumer_group

    enabled = os.getenv("DECISION_CONTROL_ENABLED")

    if enabled is not None:
        enabled = enabled.strip().lower()

        if enabled not in ("true", "false"):
            raise ValueError(
                "DECISION_CONTROL_ENABLED must be true or false"
            )

        control["enabled"] = enabled == "true"

    active_run = os.getenv("DECISION_ACTIVE_RUN_ID")

    if active_run:
        control["active_run_id"] = active_run

    if control["enabled"]:
        if not canonical_uuid(control["active_run_id"]):
            raise ValueError(
                "Enabled control requires a valid active run UUID"
            )

    return config


def reject_constant(value):
    raise ValueError(f"Invalid JSON constant: {value}")


def unique_fields(pairs):
    result = {}

    for key, value in pairs:
        if key in result:
            raise ValueError(f"Duplicate JSON field: {key}")

        result[key] = value

    return result


def decode_message(raw):
    if raw is None:
        raise ValueError("Empty Kafka message")

    payload = json.loads(
        raw.decode("utf-8"),
        object_pairs_hook=unique_fields,
        parse_constant=reject_constant,
    )

    if not isinstance(payload, dict):
        raise ValueError("JSON object required")

    return payload


class DecisionService:

    def __init__(self, config):
        self.config = config
        self.kafka = config["kafka"]
        self.engine = DecisionEngine(config)
        self.running = True

        self.metrics_received = 0
        self.events_received = 0
        self.commands_published = 0
        self.density_published = 0
        self.invalid_messages = 0

        self.consumer = Consumer({
            "bootstrap.servers": self.kafka[
                "bootstrap_servers"
            ],
            "group.id": self.kafka["consumer_group"],
            "auto.offset.reset": self.kafka[
                "auto_offset_reset"
            ],
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "max.poll.interval.ms": 300000,
        })

        self.producer = Producer({
            "bootstrap.servers": self.kafka[
                "bootstrap_servers"
            ],
            "enable.idempotence": True,
            "acks": "all",
            "delivery.timeout.ms": 30000,
        })

    def request_stop(self, *_):
        logger.info("Shutdown requested")
        self.running = False

    def publish_command(self, command):
        key = (
            f'{command["run_id"]}|'
            f'{command["junction_id"]}'
        )

        value = json.dumps(
            command,
            ensure_ascii=False,
            allow_nan=False,
            separators=(",", ":"),
        ).encode("utf-8")

        delivery = {
            "completed": False,
            "error": None,
        }

        def on_delivery(error, message):
            delivery["completed"] = True
            delivery["error"] = error

        self.producer.produce(
            topic=self.kafka["command_topic"],
            key=key.encode("utf-8"),
            value=value,
            on_delivery=on_delivery,
        )

        remaining = self.producer.flush(35)

        if (
            remaining != 0
            or not delivery["completed"]
            or delivery["error"] is not None
        ):
            raise RuntimeError(
                "Command delivery not confirmed: "
                f'{command["command_id"]} | '
                f'{delivery["error"]}'
            )

        self.commands_published += 1

        logger.info(
            "COMMAND_PUBLISHED | run=%s | junction=%s | "
            "command=%s | seq=%s | target=%s | source_s=%s",
            command["run_id"],
            command["junction_id"],
            command["command_id"],
            command["command_seq"],
            command["target_plan_id"],
            command["source_simulation_time"],
        )

    def publish_density(self, density_message):
        key = (
            f'{density_message["run_id"]}|'
            f'{density_message["junction_id"]}'
        )

        value = json.dumps(
            density_message,
            ensure_ascii=False,
            allow_nan=False,
            separators=(",", ":"),
        ).encode("utf-8")

        delivery = {
            "completed": False,
            "error": None,
        }

        def on_delivery(error, message):
            delivery["completed"] = True
            delivery["error"] = error

        self.producer.produce(
            topic=self.kafka.get(
                "density_topic", "traffic.density"
            ),
            key=key.encode("utf-8"),
            value=value,
            on_delivery=on_delivery,
        )

        remaining = self.producer.flush(35)

        if (
            remaining != 0
            or not delivery["completed"]
            or delivery["error"] is not None
        ):
            raise RuntimeError(
                "Density delivery not confirmed: "
                f'{density_message["metric_id"]} | '
                f'{delivery["error"]}'
            )

        self.density_published += 1

        logger.info(
            "DENSITY_PUBLISHED | run=%s | junction=%s | "
            "window=%s | junction_density=%s | "
            "approach_density=%s | valid=%s",
            density_message["run_id"],
            density_message["junction_id"],
            density_message["window_id"],
            density_message["junction_density_level"],
            density_message["approach_density_level"],
            density_message["valid"],
        )

    def handle_metric(self, payload):
        self.metrics_received += 1

        result = self.engine.process_metric(payload)
        density = result["density"]

        logger.info(
            "METRIC | run=%s | junction=%s | window=%s | "
            "junction_density=%s | approach_density=%s | "
            "reason=%s",
            payload.get("run_id"),
            payload.get("junction_id"),
            payload.get("window_id"),
            density.get("junction_density_level")
            if density else None,
            density.get("approach_density_level")
            if density else None,
            result["reason"],
        )

        density_message = build_density_message(
            payload, density
        )

        if density_message is not None:
            self.publish_density(density_message)
        else:
            logger.warning(
                "DENSITY_SKIPPED | metric=%s | reason=%s",
                payload.get("metric_id"),
                result["reason"],
            )

        command = result["command"]

        if command is not None:
            self.publish_command(command)

    def handle_event(self, payload, key):
        self.events_received += 1

        run_id = payload.get("run_id")
        junction_id = payload.get("junction_id")

        if (
            not isinstance(run_id, str)
            or not isinstance(junction_id, str)
        ):
            self.invalid_messages += 1
            logger.warning("Invalid event identity")
            return

        expected_key = (
            f"{run_id}|{junction_id}".encode("utf-8")
        )

        if key != expected_key:
            self.invalid_messages += 1
            logger.warning("Invalid event Kafka key")
            return

        result = self.engine.process_event(payload)

        logger.info(
            "CONTROL_EVENT | run=%s | junction=%s | "
            "command=%s | status=%s | result=%s",
            run_id,
            junction_id,
            payload.get("command_id"),
            payload.get("status"),
            result["reason"],
        )

    def commit_message(self, message):
        offsets = self.consumer.commit(
            message=message,
            asynchronous=False,
        )

        if offsets is None:
            raise RuntimeError("Offset commit not confirmed")

        for offset in offsets:
            if offset.error is not None:
                raise RuntimeError(
                    f"Offset commit failed: {offset.error}"
                )

    def run(self):
        topics = [
            self.kafka["input_topic"],
            self.kafka["event_topic"],
        ]

        logger.info(
            "DECISION_SERVICE_STARTED | broker=%s | "
            "group=%s | control_enabled=%s | active_run=%s",
            self.kafka["bootstrap_servers"],
            self.kafka["consumer_group"],
            self.config["control"]["enabled"],
            self.config["control"]["active_run_id"],
        )

        try:
            self.consumer.subscribe(topics)

            while self.running:
                message = self.consumer.poll(1.0)

                if message is None:
                    continue

                if message.error():
                    if (
                        message.error().code()
                        == KafkaError._PARTITION_EOF
                    ):
                        continue

                    if message.error().fatal():
                        raise RuntimeError(
                            str(message.error())
                        )

                    logger.warning(
                        "Kafka consumer error: %s",
                        message.error(),
                    )

                    continue

                try:
                    payload = decode_message(message.value())

                except (
                    ValueError,
                    UnicodeError,
                    RecursionError,
                ) as error:
                    self.invalid_messages += 1

                    logger.warning(
                        "INVALID_MESSAGE | topic=%s | "
                        "partition=%s | offset=%s | error=%s",
                        message.topic(),
                        message.partition(),
                        message.offset(),
                        error,
                    )

                    self.commit_message(message)
                    continue

                if message.topic() == self.kafka["input_topic"]:
                    self.handle_metric(payload)

                elif message.topic() == self.kafka["event_topic"]:
                    self.handle_event(
                        payload,
                        message.key(),
                    )

                self.commit_message(message)

        finally:
            try:
                self.producer.flush(5)
            finally:
                self.consumer.close()

            logger.info(
                "DECISION_SERVICE_STOPPED | metrics=%s | "
                "events=%s | commands=%s | density=%s | invalid=%s",
                self.metrics_received,
                self.events_received,
                self.commands_published,
                self.density_published,
                self.invalid_messages,
            )


def main():
    try:
        config = load_runtime_config()
        marker = claim_active_run(config)
        if marker is not None:
            logger.info("ACTIVE_RUN_CLAIMED | %s", marker)
        service = DecisionService(config)
    except Exception:
        logger.exception("Decision startup rejected")
        return 1

    signal.signal(signal.SIGINT, service.request_stop)
    signal.signal(signal.SIGTERM, service.request_stop)

    try:
        service.run()
    except Exception:
        logger.exception(
            "Decision service stopped due to an error"
        )
        return 1

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
