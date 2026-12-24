import csv
import json
import statistics
import subprocess
from pathlib import Path
from uuid import UUID

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "docs/nihai_deney_sonuclari"
GRAPH = OUT / "grafikler"

with (OUT / "sistem_deney_sonuclari.csv").open(
    encoding="utf-8-sig"
) as f:
    runs = list(csv.DictReader(f))

assert len(runs) == 18
assert len({r["run_id"] for r in runs}) == 18

ids = ",".join(
    "'" + str(UUID(r["run_id"])) + "'"
    for r in runs
)

query = f"""
SELECT
    run_id,
    junction_id,
    count() AS records,
    uniqExact(window_id) AS windows,
    countIf(window_complete = 1) AS complete_windows,
    count(avg_queue_extent_m) AS queue_values,
    avg(avg_queue_extent_m) AS avg_queue_m
FROM traffic.traffic_metrics FINAL
WHERE run_id IN ({ids})
GROUP BY run_id, junction_id
ORDER BY run_id, junction_id
FORMAT JSONEachRow
"""

result = subprocess.run(
    [
        "docker", "exec", "traffic-clickhouse",
        "sh", "-c",
        'exec clickhouse-client --user "$CLICKHOUSE_USER" '
        '--password "$CLICKHOUSE_PASSWORD" --query "$1"',
        "sh", query
    ],
    capture_output=True,
    text=True,
    encoding="utf-8",
    check=True
)

rows = [
    json.loads(line)
    for line in result.stdout.splitlines()
    if line.strip()
]

lookup = {
    (r["run_id"], r["junction_id"]): r
    for r in rows
}

assert len(rows) == 54

assert set(lookup) == {
    (r["run_id"], j)
    for r in runs
    for j in ("K1", "K2", "K3")
}

details = []

for run in runs:
    for junction in ("K1", "K2", "K3"):
        r = lookup[(run["run_id"], junction)]

        for field in (
            "records", "windows",
            "complete_windows", "queue_values"
        ):
            assert int(r[field]) == 120, r

        assert float(r["avg_queue_m"]) >= 0

        details.append({
            "scenario": run["scenario"],
            "seed": run["seed"],
            "mode": run["mode"],
            "run_id": run["run_id"],
            "junction_id": junction,
            "records": int(r["records"]),
            "avg_queue_m": float(r["avg_queue_m"])
        })

summary = []

for scenario in ("S1", "S2", "S3"):
    for junction in ("K1", "K2", "K3", "ALL"):
        means = {}

        for mode in ("fixed", "adaptive"):
            means[mode] = statistics.mean(
                r["avg_queue_m"]
                for r in details
                if r["scenario"] == scenario
                and r["mode"] == mode
                and (
                    junction == "ALL"
                    or r["junction_id"] == junction
                )
            )

        fixed = means["fixed"]
        adaptive = means["adaptive"]

        pct = (
            100 * (fixed - adaptive) / fixed
            if fixed > 0 else None
        )

        summary.append({
            "scenario": scenario,
            "junction_id": junction,
            "fixed_mean_m": fixed,
            "adaptive_mean_m": adaptive,
            "improvement_pct": pct
        })

def save_csv(name, data):
    with (OUT / name).open(
        "w", encoding="utf-8-sig", newline=""
    ) as f:
        writer = csv.DictWriter(
            f, fieldnames=list(data[0])
        )
        writer.writeheader()
        writer.writerows(data)

save_csv("kuyruk_deney_sonuclari.csv", details)
save_csv("kuyruk_senaryo_karsilastirmasi.csv", summary)

selected = [
    r for r in summary
    if r["junction_id"] == "ALL"
]

fixed = [r["fixed_mean_m"] for r in selected]
adaptive = [r["adaptive_mean_m"] for r in selected]

fig, ax = plt.subplots(figsize=(9, 5))

b1 = ax.bar(
    [-0.19, 0.81, 1.81], fixed, 0.38,
    label="Fixed", color="#64748b"
)

b2 = ax.bar(
    [0.19, 1.19, 2.19], adaptive, 0.38,
    label="Adaptive", color="#15803d"
)

ax.bar_label(b1, fmt="%.2f", padding=3)
ax.bar_label(b2, fmt="%.2f", padding=3)

ax.set_xticks(
    [0, 1, 2],
    ["S1 - Normal", "S2 - Ani yogunluk", "S3 - Yan yol"]
)

ax.set_ylabel("Metre")
ax.set_title("Ortalama Kuyruk Uzunlugu")
ax.set_ylim(0, max(fixed + adaptive) * 1.25)
ax.legend()
ax.grid(axis="y", alpha=0.2)
ax.set_axisbelow(True)

fig.tight_layout()
fig.savefig(
    GRAPH / "11_kuyruk_uzunlugu.png",
    dpi=200,
    bbox_inches="tight"
)
plt.close(fig)

assert len(details) == 54
assert len(summary) == 12

print("VALIDATED METRICS:", sum(r["records"] for r in details))
print("JUNCTION RESULTS:", len(details))
print("COMPARISON RESULTS:", len(summary))
print("CSV FILES CREATED: 2")
print("GRAPH CREATED: 11_kuyruk_uzunlugu.png")
print("QUEUE ANALYSIS: PASS")
