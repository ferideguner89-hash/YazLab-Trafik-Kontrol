"""Validate the calibrated S2 burst with the same fixed plan at three seeds."""
import json
import statistics
import xml.etree.ElementTree as ET
from pathlib import Path

import s1_seed_test as baseline
import s2_ani_yogunluk_test as s2

BASE = Path(__file__).resolve().parent
OUT = BASE / 'results' / 's2_seed_validation'
SEEDS = (42, 43, 44)


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    source = BASE / 's1_normal.rou.xml'
    route = OUT / 's2_ani_aday.rou.xml'
    counts = s2.build_candidate(source, route)
    demand = sum(counts.values())
    offset = BASE / 'aydin_k2_offset45.add.xml'
    logics = ET.parse(offset).getroot().findall('tlLogic')
    if len(logics) != 1 or logics[0].attrib != {'id': '8228661656', 'programID': '0', 'offset': '45'} or len(logics[0]):
        raise RuntimeError('Sabit offset dosyasi degismis.')
    prior = BASE / 'results' / 's2_calibration' / 's2_ani_aday.rou.xml'
    if prior.exists() and s2.signature(ET.parse(prior).getroot()) != s2.signature(ET.parse(route).getroot()):
        raise RuntimeError('S2 rotasi kalibrasyondan farkli.')
    intersections = json.loads((BASE / 'intersections_measurement.json').read_text(encoding='utf-8'))
    baseline.OUT = OUT
    report = OUT / 's2_seed_validation_report.json'
    payload = {'complete': False, 'seeds': list(SEEDS), 'demand': demand, 'flow_counts': counts,
               'burst_start_s': 605, 'burst_end_exclusive_s': 900, 'extra_period_s': 6, 'results': []}
    report.write_text(json.dumps(payload, indent=2), encoding='utf-8')
    for seed in SEEDS:
        name = f's2_seed_{seed}'
        print(f'\n===== S2 OFFSET45 | SEED={seed} | TALEP={demand} =====', flush=True)
        r = baseline.run(name, route, demand, intersections, seed, offset)
        r['windows'] = s2.window_metrics(OUT / f'{name}_junction_samples.csv')
        r['pending_at_1200'] = demand - r['departed_at_1200']
        r['basic_checks_passed'] = (r['departed_at_3600'] == demand and r['arrived_at_3600'] == demand
                                    and r['completed_tripinfo_count'] == demand and r['teleport_starts'] == 0
                                    and r['collision_vehicle_step_count'] == 0)
        # Delayed entry is a metric, not a failed check in a congestion scenario.
        r['burst_queue_increased'] = (r['windows']['600-900']['K1']['max_lane_queue_m'] >
                                      r['windows']['0-600']['K1']['max_lane_queue_m'])
        payload['results'].append(r)
        report.write_text(json.dumps(payload, indent=2), encoding='utf-8')
    payload['complete'] = True
    payload['all_basic_checks_passed'] = all(r['basic_checks_passed'] for r in payload['results'])
    payload['all_burst_queue_increased'] = all(r['burst_queue_increased'] for r in payload['results'])
    metrics = {}
    for key in ('mean_completed_travel_s', 'mean_completed_wait_s', 'mean_completed_depart_delay_s'):
        values = [r[key] for r in payload['results'] if r[key] is not None]
        metrics[key] = {'mean': round(statistics.mean(values), 2), 'min': min(values), 'max': max(values)} if values else None
    payload['across_seed_metrics'] = metrics
    report.write_text(json.dumps(payload, indent=2), encoding='utf-8')
    print('\n===== S2 UC SEED KARSILASTIRMASI =====')
    print('seed | tamamlanan/talep | seyahat(s) | bekleme(s) | giris gecikmesi(s) | K1 kuyruk(m) | 1200 sn giris bekleyen | kontrol')
    for r in payload['results']:
        print(f"{r['seed']} | {r['arrived_at_3600']}/{demand} | {r['mean_completed_travel_s']} | "
              f"{r['mean_completed_wait_s']} | {r['mean_completed_depart_delay_s']} | "
              f"{r['junctions_during_demand']['K1']['max_lane_queue_m']} | {r['pending_at_1200']} | "
              f"{'OK' if r['basic_checks_passed'] and r['burst_queue_increased'] else 'INCELE'}")
    print('Temel kontroller:', 'BASARILI' if payload['all_basic_checks_passed'] else 'INCELEME GEREKLI')
    print('Yogunlukta K1 kuyruk artisi:', 'DOGRULANDI' if payload['all_burst_queue_increased'] else 'INCELEME GEREKLI')
    print('Rapor:', report)


if __name__ == '__main__':
    main()
