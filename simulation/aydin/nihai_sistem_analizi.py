import csv
import json
import re
import statistics
from pathlib import Path
from datetime import datetime

BASE = Path(__file__).resolve().parent / "results"
EVIDENCE = BASE / "nihai_sistem_olcumleri"
OUT = BASE / "nihai_performans_analizi"
OUT.mkdir(parents=True, exist_ok=True)

rows = []
events = []
failures = []

pattern = re.compile(
    r"BATCH\s+(\d+)\s*\|\s*received=(\d+)"
    r"\s*\|\s*invalid=(\d+)"
    r"\s*\|\s*unknown_lanes=(\d+)"
    r"\s*\|\s*published_windows=(\d+)"
    r"\s*\|\s*pending_windows=(\d+)"
)

def utc(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00"))

for path in sorted(EVIDENCE.glob("*_timing.json")):
    run = json.loads(path.read_text(encoding="utf-8-sig"))

    scenario = run["scenario"]
    seed = run["seed"]
    mode = run["mode"]

    if run["exit_code"] != 0:
        failures.append(run)
        continue

    run_id = run.get("run_id")

    if not run_id and (scenario, seed, mode) == ("S1", 42, "fixed"):
        run_id = "c9d58e0f-c337-4273-971e-d95677115dca"

    assert run_id

    folder = BASE / (
        "canli_kafka" if mode == "fixed" else "canli_adaptif"
    ) / run_id

    tag = path.name.removesuffix("_timing.json")
    log_path = EVIDENCE / (tag + "_spark.log")

    assert log_path.is_file(), log_path

    log = log_path.read_text(
        encoding="utf-8-sig", errors="replace"
    )

    batches = [
        tuple(map(int, m.groups()))
        for m in pattern.finditer(log)
    ]

    assert batches, ("No Spark batches", tag)

    received = sum(b[1] for b in batches)
    invalid = sum(b[2] for b in batches)
    unknown = sum(b[3] for b in batches)
    published = sum(b[4] for b in batches)

    elapsed = float(run["elapsed_seconds"])
    assert elapsed > 0

    continuity_ok = (
        received == 19440
        and invalid == 0
        and unknown == 0
        and published == 360
    )

    run_events = []

    if mode == "adaptive":
        event_path = folder / "events.jsonl"
        assert event_path.is_file(), event_path

        for line in event_path.read_text(
            encoding="utf-8-sig"
        ).splitlines():

            if not line.strip():
                continue

            event = json.loads(line)

            assert event["run_id"] == run_id

            latency = None

            if event["status"] == "applied":
                latency = float(event["end_to_end_latency_ms"])

                calculated = (
                    utc(event["applied_at_utc"])
                    - utc(event["source_produced_at_utc"])
                ).total_seconds() * 1000

                assert latency >= 0
                assert abs(latency - calculated) < 1

            item = {
                "scenario": scenario,
                "seed": seed,
                "mode": mode,
                "run_id": run_id,
                "event_id": event["event_id"],
                "junction_id": event["junction_id"],
                "status": event["status"],
                "previous_plan_id": event.get("previous_plan_id"),
                "active_plan_id": event.get("active_plan_id"),
                "latency_ms": latency
            }

            events.append(item)
            run_events.append(item)

    latencies = [
        e["latency_ms"] for e in run_events
        if e["latency_ms"] is not None
    ]

    row = {
        "scenario": scenario,
        "seed": seed,
        "mode": mode,
        "run_id": run_id,
        "elapsed_seconds": elapsed,
        "spark_batches": len(batches),
        "raw_received": received,
        "invalid_records": invalid,
        "unknown_lanes": unknown,
        "published_metrics": published,
        "expected_raw": 19440,
        "expected_metrics": 360,
        "metric_completeness_pct": published / 360 * 100,
        "raw_records_per_second": (
            received / elapsed if continuity_ok else None
        ),
        "continuity_ok": continuity_ok,
        "control_events": len(run_events),
        "applied_events": len(latencies),
        "mean_latency_ms": (
            statistics.mean(latencies) if latencies else None
        ),
        "max_latency_ms": max(latencies) if latencies else None
    }

    rows.append(row)

    print(
        scenario, seed, mode,
        "| raw:", received,
        "| metrics:", published,
        "| invalid:", invalid,
        "| unknown:", unknown,
        "| events:", len(run_events),
        "| continuity:", "PASS" if continuity_ok else "CHECK"
    )

assert len(rows) == 18
assert len({r["run_id"] for r in rows}) == 18

def save_csv(filename, data):
    if not data:
        return

    with (OUT / filename).open(
        "w", encoding="utf-8-sig", newline=""
    ) as f:
        writer = csv.DictWriter(f, fieldnames=list(data[0]))
        writer.writeheader()
        writer.writerows(data)

save_csv("sistem_deney_sonuclari.csv", rows)
save_csv("kontrol_olaylari.csv", events)

print("\nCONTROL EVENTS BY JUNCTION")

for junction in ("K1", "K2", "K3"):
    selected = [
        e for e in events
        if e["junction_id"] == junction
        and e["status"] == "applied"
    ]

    print(junction, "| applied:", len(selected))

print("\nSYSTEM SUMMARY")

print("SUCCESSFUL EXPERIMENTS:", len(rows))
print("FAILED ATTEMPTS:", len(failures))
print("CONTINUITY PASS:", sum(r["continuity_ok"] for r in rows))
print("TOTAL RAW RECORDS:", sum(r["raw_received"] for r in rows))
print("TOTAL METRICS:", sum(r["published_metrics"] for r in rows))
print("TOTAL INVALID:", sum(r["invalid_records"] for r in rows))
print("TOTAL UNKNOWN LANES:", sum(r["unknown_lanes"] for r in rows))
print("TOTAL CONTROL EVENTS:", len(events))

latencies = [
    e["latency_ms"] for e in events
    if e["latency_ms"] is not None
]

if latencies:
    print("MEAN LATENCY MS:", round(statistics.mean(latencies), 3))
    print("MIN LATENCY MS:", round(min(latencies), 3))
    print("MAX LATENCY MS:", round(max(latencies), 3))

print("SYSTEM PERFORMANCE EXTRACTION: PASS")
print("OUTPUT:", OUT)
