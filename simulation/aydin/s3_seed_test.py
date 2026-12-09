"""S3 yan yol yogunlugunun uc seed ile sabit plan dogrulamasi."""
import json
import statistics
import xml.etree.ElementTree as ET
from pathlib import Path

import s1_seed_test as baseline
import s3_yan_yol_test as s3
from s2_ani_yogunluk_test import signature, window_metrics

BASE = Path(__file__).resolve().parent
OUT = BASE / 'results' / 's3_seed_validation'
SEEDS = (42, 43, 44)


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    route = OUT / 's3_yan_yol_aday.rou.xml'
    counts = s3.build_candidate(BASE / 's1_normal.rou.xml', route)
    demand = sum(counts.values())
    if demand != 108:
        raise RuntimeError('S3 talebi 108 degil.')
    offset = BASE / 'aydin_k2_offset45.add.xml'
    logics = ET.parse(offset).getroot().findall('tlLogic')
    if len(logics) != 1 or logics[0].attrib != {'id': '8228661656', 'programID': '0', 'offset': '45'} or len(logics[0]):
        raise RuntimeError('Offset dosyasi degismis.')
    prior_dir = BASE / 'results' / 's3_calibration'
    prior = prior_dir / route.name
    if prior.exists() and signature(ET.parse(prior).getroot()) != signature(ET.parse(route).getroot()):
        raise RuntimeError('S3 rotasi kalibrasyondan farkli.')
    intersections = s3.expanded_intersections()
    lane_counts = {k: len(v['measurement_lanes']) for k, v in intersections.items()}
    if lane_counts != {'K1': 12, 'K2': 9, 'K3': 6}:
        raise RuntimeError(f'Olcum bolgesi farkli: {lane_counts}')
    measurement_path = OUT / 'intersections_s3_measurement.json'
    prior_measurement = prior_dir / measurement_path.name
    if prior_measurement.exists() and json.loads(prior_measurement.read_text(encoding='utf-8')) != intersections:
        raise RuntimeError('Olcum bolgesi kalibrasyondan farkli.')
    measurement_path.write_text(json.dumps(intersections, indent=2), encoding='utf-8')
    print('Olcum seritleri:', lane_counts, flush=True)
    baseline.OUT = OUT
    report = OUT / 's3_seed_validation_report.json'
    payload = {'complete': False, 'seeds': list(SEEDS), 'demand': demand,
               'flow_counts': counts, 'burst_start_s': 605, 'burst_end_exclusive_s': 900,
               'extra_period_s': 6, 'measurement_file': measurement_path.name,
               'measurement_lane_counts': lane_counts, 'results': []}
    def save():
        report.write_text(json.dumps(payload, indent=2), encoding='utf-8')
    save()
    for seed in SEEDS:
        name = f's3_seed_{seed}'
        print(f'\n===== S3 OFFSET45 | SEED={seed} | TALEP={demand} =====', flush=True)
        r = baseline.run(name, route, demand, intersections, seed, offset)
        r['windows'] = window_metrics(OUT / f'{name}_junction_samples.csv')
        r['flow_metrics'] = s3.flow_metrics(OUT / f'{name}_tripinfo.xml')
        r['pending_at_1200'] = demand - r['departed_at_1200']
        r['basic_checks_passed'] = (r['departed_at_3600'] == demand and r['arrived_at_3600'] == demand
            and r['completed_tripinfo_count'] == demand and r['teleport_starts'] == 0
            and r['collision_vehicle_step_count'] == 0
            and {f: x['completed'] for f, x in r['flow_metrics'].items()} == counts)
        r['burst_queue_increased'] = (r['windows']['600-900']['K2']['max_lane_queue_m'] >
                                      r['windows']['0-600']['K2']['max_lane_queue_m'])
        payload['results'].append(r)
        save()
    payload['complete'] = True
    payload['all_basic_checks_passed'] = all(r['basic_checks_passed'] for r in payload['results'])
    payload['all_burst_queue_increased'] = all(r['burst_queue_increased'] for r in payload['results'])
    metrics = {}
    for key in ('mean_completed_travel_s', 'mean_completed_wait_s', 'mean_completed_depart_delay_s'):
        values = [r[key] for r in payload['results'] if r[key] is not None]
        metrics[key] = {'mean': round(statistics.mean(values), 2), 'min': min(values), 'max': max(values)} if values else None
    payload['across_seed_metrics'] = metrics
    save()
    print('\n===== S3 UC SEED KARSILASTIRMASI =====')
    print('seed | tamamlanan/talep | seyahat(s) | bekleme(s) | giris gecikmesi(s) | K2 kuyruk(m) | 1200 sn giris bekleyen | kontrol')
    for r in payload['results']:
        print(f"{r['seed']} | {r['arrived_at_3600']}/{demand} | {r['mean_completed_travel_s']} | "
              f"{r['mean_completed_wait_s']} | {r['mean_completed_depart_delay_s']} | "
              f"{r['junctions_during_demand']['K2']['max_lane_queue_m']} | {r['pending_at_1200']} | "
              f"{'OK' if r['basic_checks_passed'] and r['burst_queue_increased'] else 'INCELE'}")
    print('Temel kontroller:', 'BASARILI' if payload['all_basic_checks_passed'] else 'INCELEME GEREKLI')
    print('Yogunlukta K2 kuyruk artisi:', 'DOGRULANDI' if payload['all_burst_queue_increased'] else 'INCELEME GEREKLI')
    print('Rapor:', report)


if __name__ == '__main__':
    main()
