"""Kafka decision-window synchronization for experiments."""

import json
import time
import uuid

from confluent_kafka import Consumer, TopicPartition


class DecisionBarrier:

    def __init__(
        self, bootstrap, decision_group, run_id,
        from_beginning=False, control_mode="adaptive"
    ):
        self.run_id = run_id
        if control_mode not in ("fixed", "adaptive"):
            raise ValueError("Invalid control mode")
        self.control_mode = control_mode
        self.topic = "traffic.metrics"
        self.junctions = {"K1", "K2", "K3"}

        config = {
            "bootstrap.servers": bootstrap,
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "allow.auto.create.topics": False,
        }

        self.observer = Consumer({
            **config,
            "group.id": "experiment-observer-" + uuid.uuid4().hex
        })

        self.commit_reader = Consumer({
            **config,
            "group.id": decision_group
        })

        try:
            parts = []

            for partition in range(3):
                tp = TopicPartition(self.topic, partition)

                low, high = self.observer.get_watermark_offsets(
                    tp, timeout=10
                )

                offset = low if from_beginning else high

                parts.append(
                    TopicPartition(self.topic, partition, offset)
                )

            self.observer.assign(parts)

        except BaseException:
            self.close()
            raise

    def wait_committed(self, offsets, deadline):
        required = {
            (tp.topic, tp.partition): tp.offset
            for tp in offsets
        }

        while time.monotonic() < deadline:
            remaining = deadline - time.monotonic()

            committed = self.commit_reader.committed(
                offsets, timeout=min(5, remaining)
            )

            observed = {
                (tp.topic, tp.partition): tp.offset
                for tp in committed
                if tp.error is None
            }

            if all(
                observed.get(key, -1) >= offset
                for key, offset in required.items()
            ):
                return

            time.sleep(0.2)

        raise TimeoutError("Decision offset commit timeout")

    def wait_window(self, window_end_s, timeout=120):
        deadline = time.monotonic() + timeout
        seen = {}
        offsets = {}

        while set(seen) != self.junctions:
            remaining = deadline - time.monotonic()

            if remaining <= 0:
                raise TimeoutError(
                    f"Window {window_end_s}: "
                    f"received {sorted(seen)}"
                )

            msg = self.observer.poll(min(1, remaining))

            if msg is None:
                continue

            if msg.error():
                raise RuntimeError(str(msg.error()))

            row = json.loads(msg.value())

            if row.get("run_id") != self.run_id:
                continue

            if row.get("window_end_s") != window_end_s:
                continue

            j = row.get("junction_id")

            if (
                j not in self.junctions
                or row.get("window_complete") is not True
                or row.get("control_mode") != self.control_mode
                or not row.get("source_produced_at_utc")
            ):
                raise RuntimeError("Invalid experiment metric")

            if j in seen and seen[j] != row["metric_id"]:
                raise RuntimeError("Conflicting metric identity")

            seen[j] = row["metric_id"]

            key = (msg.topic(), msg.partition())

            offsets[key] = max(
                offsets.get(key, 0), msg.offset() + 1
            )

        required = [
            TopicPartition(topic, partition, offset)
            for (topic, partition), offset in offsets.items()
        ]

        self.wait_committed(required, deadline)

        print(
            f"BARRIER OK | window={window_end_s} "
            f"| junctions={sorted(seen)}",
            flush=True
        )

        return seen

    def close(self):
        try:
            self.observer.close()
        finally:
            self.commit_reader.close()



def drain_commands(consumer, positions, timeout=120):
    """Read commands through confirmed Kafka high-water offsets."""
    from datetime import datetime, timezone

    deadline = time.monotonic() + timeout
    targets = {}
    messages = []

    for partition in sorted(positions):
        remaining = deadline - time.monotonic()

        if remaining <= 0:
            raise TimeoutError("Command watermark timeout")

        tp = TopicPartition("control.commands", partition)

        low, high = consumer.get_watermark_offsets(
            tp, timeout=min(10, remaining)
        )

        if not low <= positions[partition] <= high:
            raise RuntimeError("Invalid command offset")

        targets[partition] = high

    while any(
        positions[p] < targets[p]
        for p in targets
    ):
        remaining = deadline - time.monotonic()

        if remaining <= 0:
            raise TimeoutError(
                f"Command drain timeout: {positions} / {targets}"
            )

        msg = consumer.poll(min(1, remaining))

        if msg is None:
            continue

        if msg.error():
            raise RuntimeError(str(msg.error()))

        if msg.topic() != "control.commands":
            raise RuntimeError("Unexpected command topic")

        partition = msg.partition()

        if partition not in positions:
            raise RuntimeError("Unexpected command partition")

        if msg.offset() < positions[partition]:
            raise RuntimeError("Command offset moved backwards")

        positions[partition] = msg.offset() + 1

        received = datetime.now(timezone.utc).isoformat().replace(
            "+00:00", "Z"
        )

        messages.append((msg, received))

    return messages
