import argparse
import json
import os
import subprocess
import sys
import time
import uuid
from pathlib import Path

from confluent_kafka import Consumer, TopicPartition
from ortak_olcum_test import BASE, SCENARIOS, INTERVAL, load_measurements
from deney_senkronizasyonu import drain_commands

ROOT = Path(os.getenv("EXPERIMENT_RESULTS_DIR", str(BASE / "results" / "nihai_deneyler_birlesik")))
IMAGE = os.getenv("EXPERIMENT_DECISION_IMAGE", "traffic-decision:1.0")
NETWORK = os.getenv("EXPERIMENT_DOCKER_NETWORK", "yazlab-trafik-kontrol_default")
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
KAFKA_CONTAINER = os.getenv("EXPERIMENT_KAFKA_CONTAINER", "traffic-kafka")
CLICKHOUSE_CONTAINER = os.getenv("EXPERIMENT_CLICKHOUSE_CONTAINER", "traffic-clickhouse")
INTERNAL_BOOTSTRAP = os.getenv("EXPERIMENT_INTERNAL_BOOTSTRAP", "kafka:29092")
DECISION_STATE_VOLUME = os.getenv("EXPERIMENT_DECISION_STATE_VOLUME", "traffic-decision-final-state")

DURATION = 3600
PACE = 10


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def command(args, timeout=60):
    return subprocess.check_output(
        args,
        stderr=subprocess.STDOUT,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=timeout
    ).strip()


def consumer(group):
    return Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": group,
        "enable.auto.commit": False,
        "enable.auto.offset.store": False
    })


def initialize_group(group):
    c = consumer(group)

    try:
        offsets = []

        for topic in ("traffic.metrics", "control.events"):
            for partition in range(3):
                tp = TopicPartition(topic, partition)

                _, high = c.get_watermark_offsets(
                    tp, timeout=10
                )

                offsets.append(
                    TopicPartition(topic, partition, high)
                )

        result = c.commit(
            offsets=offsets,
            asynchronous=False
        )

        require(
            result and all(p.error is None for p in result),
            "Decision group initialization failed"
        )

    finally:
        c.close()


def wait_ready(group):
    deadline = time.monotonic() + 90

    while time.monotonic() < deadline:
        output = command([
            "docker", "exec", KAFKA_CONTAINER,
            "/opt/kafka/bin/kafka-consumer-groups.sh",
            "--bootstrap-server", INTERNAL_BOOTSTRAP,
            "--describe", "--group", group,
            "--members", "--verbose"
        ])

        if "(0,1,2), (0,1,2)" in output:
            return

        time.sleep(2)

    raise TimeoutError("Decision consumer not ready")


def query(sql):
    return command([
        "docker", "exec", CLICKHOUSE_CONTAINER,
        "clickhouse-client",
        "--user", "traffic_user",
        "--password", os.getenv(
            "CLICKHOUSE_PASSWORD", "traffic_local_dev"
        ),
        "--query", sql
    ])


def verify_storage(run, event_count):
    deadline = time.monotonic() + 180

    measurements, _ = load_measurements()
    junctions = sorted(measurements)
    tls_count = sum(len(info["tls_ids"]) for info in measurements.values())
    cfg = json.loads(
        (BASE.parents[1] / "config" / "streaming_config.json").read_text(encoding="utf-8")
    )["metrics"]
    sample_interval = cfg["sample_interval_s"]
    window_size = cfg["window_size_s"]
    require(sample_interval == INTERVAL, "Sample interval mismatch")
    require(DURATION % window_size == 0, "Invalid window duration")
    require(DURATION % sample_interval == 0, "Invalid sample duration")
    window_count = DURATION // window_size
    expected = {
        "traffic_metrics": window_count * len(junctions),
        "traffic_density": window_count * len(junctions),
        "signal_states": DURATION // sample_interval * tls_count,
        "control_events": event_count
    }

    while time.monotonic() < deadline:
        actual = {
            table: int(query(
                f"SELECT count() FROM traffic.{table} FINAL "
                f"WHERE run_id = '{run}'"
            ))
            for table in expected
        }

        if actual == expected:
            break

        time.sleep(3)

    else:
        raise RuntimeError(
            f"Storage mismatch: {actual} / {expected}"
        )

    density = query(
        "SELECT junction_id, count(), "
        "uniqExact(window_id), countIf(valid = 1), "
        "countIf(metric_id IN ("
        "SELECT metric_id FROM traffic.traffic_metrics FINAL "
        f"WHERE run_id = '{run}')) "
        "FROM traffic.traffic_density FINAL "
        f"WHERE run_id = '{run}' "
        "GROUP BY junction_id ORDER BY junction_id"
    )

    require(
        density.splitlines() == [
            f"{j}\t{window_count}\t{window_count}\t{window_count}\t{window_count}"
            for j in junctions
        ],
        "Density window validation failed: " + density
    )

    print("STORAGE VALIDATED:", actual, flush=True)

    return actual


def execute(scenario, seed, mode):
    run = str(uuid.uuid4())
    group = "traffic-decision-exp-" + run
    name = "traffic-decision-exp-" + run[:8]

    adaptive = mode == "adaptive"

    folder = BASE / "results" / (
        "canli_adaptif" if adaptive else "canli_kafka"
    ) / run

    script = BASE / (
        "canli_adaptif_kontrol.py"
        if adaptive else "canli_kafka_producer.py"
    )

    entry = {
        "run_id": run,
        "scenario": scenario,
        "seed": seed,
        "mode": mode,
        "duration_s": DURATION,
        "pace": PACE,
        "decision_image": IMAGE,
        "decision_group": group,
        "passed": False
    }

    observer = None
    started = False

    print("\nEXPERIMENT START:", entry, flush=True)

    try:
        initialize_group(group)

        observer = consumer("experiment-audit-" + run)
        positions = {}

        for partition in range(3):
            tp = TopicPartition("control.commands", partition)

            _, high = observer.get_watermark_offsets(
                tp, timeout=10
            )

            positions[partition] = high

        args = [
            "docker", "run", "-d",
            "--name", name,
            "--network", NETWORK,
            "-v",
            DECISION_STATE_VOLUME + ":/decision-state",
            "-e", "DECISION_STATE_DIR=/decision-state",
            "-e", "KAFKA_BOOTSTRAP_SERVERS=" + INTERNAL_BOOTSTRAP,
            "-e", "DECISION_DENSITY_TOPIC=traffic.density",
            "-e",
            "DECISION_CONTROL_ENABLED=" +
            ("true" if adaptive else "false"),
            "-e", "DECISION_CONSUMER_GROUP=" + group
        ]

        if adaptive:
            args += [
                "-e", "DECISION_ACTIVE_RUN_ID=" + run
            ]

        command(args + [IMAGE])
        started = True

        wait_ready(group)

        env = os.environ.copy()
        env["KAFKA_BOOTSTRAP_SERVERS"] = BOOTSTRAP

        start = time.monotonic()

        with (ROOT / f"{run}.simulation.log").open(
            "w", encoding="utf-8"
        ) as log:

            process = subprocess.Popen(
                [
                    sys.executable, "-u", str(script),
                    "--scenario", scenario,
                    "--seed", str(seed),
                    "--duration", str(DURATION),
                    "--pace", str(PACE),
                    "--run-id", run,
                    "--decision-group", group
                ],
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                encoding="utf-8",
                errors="replace"
            )

            try:
                for line in process.stdout:
                    print(line, end="", flush=True)
                    log.write(line)
                    log.flush()

                require(
                    process.wait() == 0,
                    "Simulation failed"
                )
            finally:
                if process.poll() is None:
                    process.terminate()
                    process.wait(timeout=30)

        entry["elapsed_seconds"] = (
            time.monotonic() - start
        )

        report = json.loads(
            (folder / "report.json").read_text(
                encoding="utf-8"
            )
        )

        require(
            report["run_id"] == run
            and report["complete"]
            and report["synchronized"],
            "Invalid simulation report"
        )

        require(
            report["departed"] == report["arrived"]
            == SCENARIOS[scenario][1],
            "Vehicle completion mismatch"
        )

        events = []

        if adaptive:
            require(
                report["passed"]
                and not report["test_only"]
                and not report["ignored"]
                and not report["delivery_errors"],
                "Adaptive validation failed"
            )

            events = [
                json.loads(line)
                for line in (folder / "events.jsonl")
                .read_text(encoding="utf-8").splitlines()
            ]

        observer.assign([
            TopicPartition("control.commands", p, offset)
            for p, offset in positions.items()
        ])

        messages = drain_commands(observer, positions)

        commands = [
            json.loads(msg.value())
            for msg, _ in messages
        ]

        require(
            all(c["run_id"] == run for c in commands),
            "Unexpected external command"
        )

        command_ids = [c["command_id"] for c in commands]
        event_ids = [e["command_id"] for e in events]

        require(
            len(command_ids) == len(set(command_ids))
            and sorted(command_ids) == sorted(event_ids),
            "Command/event reconciliation failed"
        )

        require(
            adaptive or not commands,
            "Unexpected fixed control command"
        )

        require(
            not any(e["status"] == "failed" for e in events),
            "Control application failure"
        )

        entry["commands"] = len(commands)
        entry["storage"] = verify_storage(run, len(events))
        entry["report"] = report
        entry["passed"] = True

    except BaseException as exc:
        entry["error"] = repr(exc)
        raise

    finally:
        try:
            if observer is not None:
                observer.close()

            if started:
                command(["docker", "stop", name])

                logs = command(["docker", "logs", name])

                (ROOT / f"{run}.decision.log").write_text(
                    logs, encoding="utf-8"
                )

        except Exception as exc:
            entry["passed"] = False
            entry["cleanup_error"] = repr(exc)
            raise

        finally:
            with (ROOT / "manifest.jsonl").open(
                "a", encoding="utf-8"
            ) as manifest:
                manifest.write(
                    json.dumps(entry, ensure_ascii=False)
                    + "\n"
                )

    print("EXPERIMENT PASSED:", run, flush=True)


def main():
    p = argparse.ArgumentParser()

    p.add_argument("--scenario", choices=SCENARIOS)
    p.add_argument("--seed", type=int, choices=[42, 43, 44])
    p.add_argument("--mode", choices=["fixed", "adaptive"])

    a = p.parse_args()

    ROOT.mkdir(parents=True, exist_ok=True)

    manifest = ROOT / "manifest.jsonl"

    completed = set()

    if manifest.exists():
        for line in manifest.read_text(
            encoding="utf-8"
        ).splitlines():

            row = json.loads(line)

            if row["passed"]:
                completed.add((
                    row["scenario"],
                    row["seed"],
                    row["mode"]
                ))

    for scenario in ([a.scenario] if a.scenario else SCENARIOS):
        for seed in ([a.seed] if a.seed else [42, 43, 44]):
            for mode in ([a.mode] if a.mode else ["fixed", "adaptive"]):

                if (scenario, seed, mode) in completed:
                    print("SKIP COMPLETED:", scenario, seed, mode)
                    continue

                execute(scenario, seed, mode)


if __name__ == "__main__":
    main()
