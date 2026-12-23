import argparse
import json
import logging
import os
import time

from collections import Counter
from itertools import groupby
from pathlib import Path
from confluent_kafka import Producer

replay_data_dir = os.getenv("REPLAY_DATA_DIR")

if replay_data_dir:
    DATA_DIR = Path(replay_data_dir)
else:
    PROJECT_ROOT = Path(__file__).resolve().parents[2]
    DATA_DIR = PROJECT_ROOT / "data" / "samples"

BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "localhost:9092"
)

TRAFFIC_TOPIC = "traffic.raw"
SIGNALS_TOPIC = "signals.raw"

SCENARIOS = ("S1", "S2", "S3")

EXPECTED_TRAFFIC_COUNT = 19440
EXPECTED_SIGNALS_COUNT = 7200

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logger = logging.getLogger("replay-producer")


def load_jsonl(file_path, topic):
    """JSONL dosyasini okuyarak Kafka mesajlarini hazirlar."""

    records = []

    with file_path.open("r", encoding="utf-8") as file:

        for line_number, line in enumerate(file, start=1):

            line = line.strip()

            if not line:
                continue

            try:
                record = json.loads(line)

                if record["schema_version"] != 1:
                    raise ValueError("Unsupported schema version")

                key = (
                    f"{record['run_id']}|"
                    f"{record['junction_id']}"
                )

                records.append({
                    "topic": topic,
                    "key": key,
                    "simulation_time": record["simulation_time"],
                    "record": record,
                    "value": line.encode("utf-8")
                })

            except (json.JSONDecodeError, KeyError, ValueError) as error:

                raise ValueError(
                    f"Invalid record: {file_path}, "
                    f"line={line_number}, error={error}"
                ) from error

    return records


def load_scenario(scenario):
    """Secilen senaryonun trafik ve sinyal verilerini yukler."""

    scenario_name = scenario.lower()

    traffic_file = (
        DATA_DIR / "traffic" /
        f"{scenario_name}_traffic.jsonl"
    )

    signals_file = (
        DATA_DIR / "signals" /
        f"{scenario_name}_signals.jsonl"
    )

    traffic_records = load_jsonl(
        traffic_file,
        TRAFFIC_TOPIC
    )

    signals_records = load_jsonl(
        signals_file,
        SIGNALS_TOPIC
    )

    if len(traffic_records) != EXPECTED_TRAFFIC_COUNT:
        raise ValueError("Unexpected traffic record count")

    if len(signals_records) != EXPECTED_SIGNALS_COUNT:
        raise ValueError("Unexpected signals record count")

    records = traffic_records + signals_records

    run_ids = {
        item["record"]["run_id"]
        for item in records
    }

    if len(run_ids) != 1:
        raise ValueError("Run ID mismatch")

    if any(
        item["record"]["scenario_id"] != scenario
        for item in records
    ):
        raise ValueError("Scenario ID mismatch")

    records.sort(
        key=lambda item: item["simulation_time"]
    )

    logger.info(
        "Scenario=%s | Traffic=%d | Signals=%d | Total=%d",
        scenario,
        len(traffic_records),
        len(signals_records),
        len(records)
    )

    return records


def create_producer():
    """Kafka Producer nesnesini olusturur."""

    return Producer({
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "client.id": "traffic-replay-producer",
        "acks": "all",
        "enable.idempotence": True,
        "linger.ms": 10,
        "compression.type": "lz4",
        "message.timeout.ms": 30000
    })


def replay_scenario(scenario, speed, max_steps=None):
    """Verileri simulasyon zamanina gore Kafka'ya gonderir."""

    records = load_scenario(scenario)
    producer = create_producer()

    delivered = Counter()
    failed = Counter()
    queued = Counter()

    def delivery_report(error, message):

        if error is not None:

            failed[message.topic()] += 1

            logger.error(
                "Delivery failed: %s",
                error
            )

        else:

            delivered[message.topic()] += 1

    # Kafka baglantisini kontrol et
    metadata = producer.list_topics(timeout=10)

    for topic in (TRAFFIC_TOPIC, SIGNALS_TOPIC):

        if (
            topic not in metadata.topics
            or metadata.topics[topic].error is not None
        ):
            raise RuntimeError(
                f"Kafka topic unavailable: {topic}"
            )

    logger.info(
        "Kafka connected: %s",
        BOOTSTRAP_SERVERS
    )

    logger.info(
        "Replay started | Scenario=%s | Speed=%sx",
        scenario,
        speed
    )

    start_time = time.monotonic()
    first_simulation_time = records[0]["simulation_time"]
    step_count = 0

    try:

        grouped_records = groupby(
            records,
            key=lambda item: item["simulation_time"]
        )

        for simulation_time, group in grouped_records:

            if max_steps is not None and step_count >= max_steps:
                break

            # Replay hizini simulasyon zamanina gore ayarla
            if speed > 0:

                target_elapsed = (
                    simulation_time - first_simulation_time
                ) / speed

                remaining = target_elapsed - (
                    time.monotonic() - start_time
                )

                if remaining > 0:
                    time.sleep(remaining)

            for item in group:

                while True:

                    try:

                        producer.produce(
                            topic=item["topic"],
                            key=item["key"].encode("utf-8"),
                            value=item["value"],
                            on_delivery=delivery_report
                        )

                        queued[item["topic"]] += 1
                        break

                    except BufferError:
                        producer.poll(1)

                producer.poll(0)

            step_count += 1

            if step_count % 12 == 0:

                logger.info(
                    "Progress | simulation_time=%ds | queued=%d",
                    simulation_time,
                    sum(queued.values())
                )

    finally:

        remaining_messages = producer.flush(40)

        logger.info("Replay summary")
        logger.info("Processed steps: %d", step_count)

        logger.info(
            "Traffic delivered: %d",
            delivered[TRAFFIC_TOPIC]
        )

        logger.info(
            "Signals delivered: %d",
            delivered[SIGNALS_TOPIC]
        )

        logger.info(
            "Total delivered: %d",
            sum(delivered.values())
        )

        logger.info(
            "Failed messages: %d",
            sum(failed.values())
        )

        logger.info(
            "Pending messages: %d",
            remaining_messages
        )

        logger.info(
            "Elapsed time: %.2f seconds",
            time.monotonic() - start_time
        )

    if (
        remaining_messages
        or sum(failed.values())
        or delivered != queued
    ):
        raise RuntimeError(
            "Replay completed with delivery errors"
        )

    logger.info("Replay completed successfully")


def main():

    parser = argparse.ArgumentParser(
        description="SUMO Kafka Replay Producer"
    )

    parser.add_argument(
        "--scenario",
        choices=SCENARIOS,
        default="S1"
    )

    parser.add_argument(
        "--speed",
        type=float,
        default=1.0,
        help="Replay speed. Use 0 for maximum speed."
    )

    parser.add_argument(
        "--max-steps",
        type=int,
        default=None,
        help="Limit the number of simulation snapshots."
    )

    args = parser.parse_args()

    if not 0 <= args.speed < float("inf"):
        parser.error("Speed must be finite and non-negative")

    if args.max_steps is not None and args.max_steps <= 0:
        parser.error("Max steps must be positive")

    replay_scenario(
        scenario=args.scenario,
        speed=args.speed,
        max_steps=args.max_steps
    )


if __name__ == "__main__":
    main()