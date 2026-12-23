import csv
import statistics
from pathlib import Path

import matplotlib
matplotlib.use("Agg")

import matplotlib.pyplot as plt
import numpy as np

BASE = Path(__file__).resolve().parent / "results"
OUT = BASE / "nihai_performans_analizi"
GRAPH = OUT / "grafikler"
GRAPH.mkdir(parents=True, exist_ok=True)

def read_csv(name):
    with (OUT / name).open(encoding="utf-8-sig") as f:
        return list(csv.DictReader(f))

traffic = read_csv("trafik_senaryo_ortalamalari.csv")
system = read_csv("sistem_deney_sonuclari.csv")
events = read_csv("kontrol_olaylari.csv")

scenarios = ["S1", "S2", "S3"]
labels = ["S1 - Normal", "S2 - Ani yogunluk", "S3 - Yan yol"]
x = np.arange(3)

assert len(traffic) == 15
assert len(system) == 18
assert len(events) == 12

fixed_color = "#64748b"
adaptive_color = "#15803d"

def finish(fig, ax, filename):
    ax.grid(axis="y", alpha=0.2)
    ax.set_axisbelow(True)
    fig.tight_layout()
    fig.savefig(GRAPH / filename, dpi=200, bbox_inches="tight")
    plt.close(fig)
    print("CREATED:", filename)

def comparison(fixed, adaptive, title, unit, filename):
    fig, ax = plt.subplots(figsize=(9, 5))

    b1 = ax.bar(x - 0.19, fixed, 0.38,
                label="Fixed", color=fixed_color)
    b2 = ax.bar(x + 0.19, adaptive, 0.38,
                label="Adaptive", color=adaptive_color)

    ax.bar_label(b1, fmt="%.2f", padding=3)
    ax.bar_label(b2, fmt="%.2f", padding=3)

    ax.set_xticks(x, labels)
    ax.set_title(title, fontweight="bold")
    ax.set_ylabel(unit)
    ax.set_ylim(0, max(fixed + adaptive) * 1.25)
    ax.legend()

    finish(fig, ax, filename)

metrics = [
    ("avg_waiting_s", "Ortalama Bekleme Suresi",
     "Saniye", "01_bekleme_suresi.png"),

    ("avg_travel_s", "Ortalama Seyahat Suresi",
     "Saniye", "02_seyahat_suresi.png"),

    ("avg_speed_kmh", "Ortalama Arac Hizi",
     "km/sa", "03_ortalama_hiz.png"),

    ("avg_stops", "Ortalama Durus Sayisi",
     "Durus/arac", "04_durus_sayisi.png"),

    ("throughput_veh_h", "Trafik Throughput",
     "Arac/saat", "05_throughput.png")
]

for metric, title, unit, filename in metrics:
    selected = [
        next(r for r in traffic
             if r["scenario"] == s and r["metric"] == metric)
        for s in scenarios
    ]

    comparison(
        [float(r["fixed_mean"]) for r in selected],
        [float(r["adaptive_mean"]) for r in selected],
        title, unit, filename
    )

fig, ax = plt.subplots(figsize=(11, 6))

short_labels = ["Bekleme", "Seyahat", "Hiz", "Durus", "Throughput"]
positions = np.arange(5)

for i, scenario in enumerate(scenarios):
    values = [
        float(next(
            r["improvement_pct"] for r in traffic
            if r["scenario"] == scenario
            and r["metric"] == metric
        ))
        for metric, _, _, _ in metrics
    ]

    bars = ax.bar(
        positions + (i - 1) * 0.25,
        values, 0.25, label=scenario
    )
    ax.bar_label(bars, fmt="%.1f", padding=3, fontsize=8)

ax.set_xticks(positions, short_labels)
ax.set_ylabel("Iyilesme (%)")
ax.set_title("Fixed - Adaptive Yuzdesel Performans Karsilastirmasi")
ax.legend()
ax.axhline(0, color="black", linewidth=0.8)
ax.margins(y=0.15)

finish(fig, ax, "06_yuzdesel_iyilesme.png")

rates = {}

for mode in ("fixed", "adaptive"):
    rates[mode] = [
        statistics.mean(
            float(r["raw_records_per_second"])
            for r in system
            if r["scenario"] == s and r["mode"] == mode
        )
        for s in scenarios
    ]

comparison(
    rates["fixed"],
    rates["adaptive"],
    "Ortalama Uctan Uca Kayit Isleme Hizi",
    "Kayit/saniye",
    "07_kayit_isleme_hizi.png"
)

applied = [r for r in events if r["status"] == "applied"]

latencies = [
    float(r["latency_ms"]) / 1000
    for r in applied
]

fig, ax = plt.subplots(figsize=(9, 5))

bars = ax.bar(
    ["Minimum", "Ortalama", "Maksimum"],
    [min(latencies), statistics.mean(latencies), max(latencies)],
    color="#2563eb"
)

ax.bar_label(bars, fmt="%.3f", padding=3)
ax.set_ylim(0, max(latencies) * 1.2)
ax.set_ylabel("Saniye")
ax.set_title("UTC Uctan Uca Kontrol Gecikmesi")

finish(fig, ax, "08_kontrol_gecikmesi.png")

fig, ax = plt.subplots(figsize=(8, 5))

counts = [
    sum(r["junction_id"] == j for r in applied)
    for j in ("K1", "K2", "K3")
]

bars = ax.bar(["K1", "K2", "K3"], counts, color="#15803d")

ax.bar_label(bars, padding=3)
ax.set_ylim(0, max(counts) + 2)
ax.set_ylabel("Kontrol olayi")
ax.set_title("Kavsaklara Gore Uygulanan Adaptif Kontrol")

finish(fig, ax, "09_kavsak_kontrol_olaylari.png")

fig, ax = plt.subplots(figsize=(8, 5))

complete = [
    100 * sum(
        r["continuity_ok"].lower() == "true"
        for r in system if r["scenario"] == s
    ) / 6
    for s in scenarios
]

bars = ax.bar(labels, complete, color="#15803d")

ax.bar_label(bars, fmt="%.0f%%", padding=3)
ax.set_ylim(0, 115)
ax.set_ylabel("Basarili deney orani (%)")
ax.set_title("Tamamlanan Deneylerde Veri Butunlugu")

finish(fig, ax, "10_veri_butunlugu.png")

print()
print("GRAPHS CREATED:", len(list(GRAPH.glob("*.png"))))
print("GRAPH GENERATION: PASS")
print("OUTPUT:", GRAPH)
