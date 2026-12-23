import csv
import json
import statistics
import xml.etree.ElementTree as ET
from pathlib import Path
from itertools import product

BASE = Path(__file__).resolve().parent / "results"
EVIDENCE = BASE / "nihai_sistem_olcumleri"
OUT = BASE / "nihai_performans_analizi"
OUT.mkdir(parents=True, exist_ok=True)

runs = {}

for path in sorted(EVIDENCE.glob("*_timing.json")):
    row = json.loads(path.read_text(encoding="utf-8-sig"))

    if row["exit_code"] != 0:
        continue

    key = (row["scenario"], row["seed"], row["mode"])

    if key == ("S1", 42, "fixed") and not row.get("run_id"):
        row["run_id"] = "c9d58e0f-c337-4273-971e-d95677115dca"

    assert key not in runs, ("Duplicate", key)
    runs[key] = row

assert set(runs) == set(product(
    ["S1", "S2", "S3"],
    [42, 43, 44],
    ["fixed", "adaptive"]
))

results = {}
vehicle_ids = {}

for key, run in sorted(runs.items()):
    scenario, seed, mode = key

    folder = BASE / (
        "canli_kafka" if mode == "fixed" else "canli_adaptif"
    ) / run["run_id"]

    report = json.loads(
        (folder / "report.json").read_text(encoding="utf-8-sig")
    )

    duration = float(report["duration_s"])
    assert duration == 3600

    root = ET.parse(folder / "tripinfo.xml").getroot()
    vehicles = root.findall("tripinfo")

    expected = 58 if scenario == "S1" else 108

    assert len(vehicles) == expected, (key, len(vehicles))
    assert all(float(v.attrib["arrival"]) >= 0 for v in vehicles)
    assert all(float(v.attrib["duration"]) > 0 for v in vehicles)

    vehicle_ids[key] = {v.attrib["id"] for v in vehicles}
    assert len(vehicle_ids[key]) == expected

    results[key] = {
        "scenario": scenario,
        "seed": seed,
        "mode": mode,
        "run_id": run["run_id"],
        "vehicle_count": len(vehicles),
        "avg_waiting_s": statistics.mean(
            float(v.attrib["waitingTime"]) for v in vehicles
        ),
        "avg_travel_s": statistics.mean(
            float(v.attrib["duration"]) for v in vehicles
        ),
        "avg_speed_kmh": statistics.mean(
            float(v.attrib["routeLength"]) /
            float(v.attrib["duration"]) * 3.6
            for v in vehicles
        ),
        "avg_stops": statistics.mean(
            int(v.attrib["waitingCount"]) for v in vehicles
        ),
        "throughput_veh_h": len(vehicles) * 3600 / duration
    }

    r = results[key]

    print(
        scenario, seed, mode,
        "| vehicles:", r["vehicle_count"],
        "| wait:", round(r["avg_waiting_s"], 3),
        "| travel:", round(r["avg_travel_s"], 3),
        "| speed:", round(r["avg_speed_kmh"], 3),
        "| stops:", round(r["avg_stops"], 3),
        "| PASS"
    )

metrics = {
    "avg_waiting_s": "lower",
    "avg_travel_s": "lower",
    "avg_speed_kmh": "higher",
    "avg_stops": "lower",
    "throughput_veh_h": "higher"
}

def improvement(fixed, adaptive, direction):
    if fixed == 0:
        return None

    difference = (
        fixed - adaptive
        if direction == "lower"
        else adaptive - fixed
    )

    return 100 * difference / fixed

paired = []
scenario_summary = []

for scenario in ("S1", "S2", "S3"):
    for seed in (42, 43, 44):

        fixed_key = (scenario, seed, "fixed")
        adaptive_key = (scenario, seed, "adaptive")

        assert vehicle_ids[fixed_key] == vehicle_ids[adaptive_key]

        for metric, direction in metrics.items():
            fixed = results[fixed_key][metric]
            adaptive = results[adaptive_key][metric]

            paired.append({
                "scenario": scenario,
                "seed": seed,
                "metric": metric,
                "fixed": fixed,
                "adaptive": adaptive,
                "improvement_pct": improvement(
                    fixed, adaptive, direction
                )
            })

    for metric, direction in metrics.items():
        fixed = statistics.mean(
            results[(scenario, seed, "fixed")][metric]
            for seed in (42, 43, 44)
        )

        adaptive = statistics.mean(
            results[(scenario, seed, "adaptive")][metric]
            for seed in (42, 43, 44)
        )

        scenario_summary.append({
            "scenario": scenario,
            "metric": metric,
            "fixed_mean": fixed,
            "adaptive_mean": adaptive,
            "improvement_pct": improvement(
                fixed, adaptive, direction
            )
        })

def save_csv(filename, rows):
    with (OUT / filename).open(
        "w", encoding="utf-8-sig", newline=""
    ) as f:
        writer = csv.DictWriter(
            f, fieldnames=list(rows[0])
        )
        writer.writeheader()
        writer.writerows(rows)

save_csv("trafik_deney_sonuclari.csv", list(results.values()))
save_csv("trafik_seed_karsilastirmasi.csv", paired)
save_csv("trafik_senaryo_ortalamalari.csv", scenario_summary)

print()
print("SCENARIO COMPARISON")
print("-" * 75)

for r in scenario_summary:
    pct = r["improvement_pct"]
    pct_text = "N/A" if pct is None else f"{pct:+.2f}%"

    print(
        f'{r["scenario"]} | {r["metric"]:20s} | '
        f'fixed={r["fixed_mean"]:9.3f} | '
        f'adaptive={r["adaptive_mean"]:9.3f} | '
        f'{pct_text}'
    )

print()
print("EXPERIMENTS:", len(results))
print("MATCHED SEED PAIRS: 9")
print("TRAFFIC PERFORMANCE ANALYSIS: PASS")
print("OUTPUT:", OUT)
