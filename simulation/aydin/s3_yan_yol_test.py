"""S3 kalibrasyonu: S1 + K2 yan yaklasiminda 50 ek arac.
S1 ve S3 ayni olcum bolgesi, seed ve sabit plan ile karsilastirilir.
"""
import json
import statistics
import xml.etree.ElementTree as ET
from pathlib import Path

import normal_senaryo_test as calibration
import s1_seed_test as baseline
from s2_ani_yogunluk_test import flow_counts, signature, window_metrics, WINDOWS

BASE = Path(__file__).resolve().parent
OUT = BASE / 'results' / 's3_calibration'
SEED = 42
EXTRA_LANES = ['192776700#8_0', '192776700#9_0']
EXPECTED = {'ileri': 20, 'geri': 20, 'yan_k1': 6, 'yan_k2': 6, 'yan_k3': 6}


def build_candidate(source, target):
    root = ET.parse(source).getroot()
    vtype, routes = calibration.build_routes()
    old_out = calibration.OUT
    try:
        calibration.OUT = target.parent
        reference, count = calibration.write_routes(vtype, routes, 's3_s1_reference', 60, 200)
    finally:
        calibration.OUT = old_out
    if count != 58 or signature(root) != signature(ET.parse(reference).getroot()):
        raise ValueError('S1 dogrulanmis rota tanimiyla ayni degil.')
    if flow_counts(root) != EXPECTED:
        raise ValueError('S1 arac talebi farkli.')
    before = signature(root)
    extra = dict(root.find("flow[@id='yan_k2']").attrib)
    extra.update(id='yogun_yan_k2', begin='605', end='900', period='6')
    ET.SubElement(root, 'flow', extra)
    counts = flow_counts(root)
    if signature(root)[:-1] != before or counts != {**EXPECTED, 'yogun_yan_k2': 50}:
        raise RuntimeError('S3 talep kontrolu basarisiz.')
    ET.indent(root, space='  ')
    ET.ElementTree(root).write(target, encoding='utf-8', xml_declaration=True)
    return counts


def expanded_intersections():
    data = json.loads((BASE / 'intersections_measurement.json').read_text(encoding='utf-8'))
    net = ET.parse(BASE / 'aydin.net.xml').getroot()
    lane_lengths = {l.get('id'): float(l.get('length')) for e in net.findall('edge') for l in e.findall('lane')}
    for lane in EXTRA_LANES:
        if lane not in lane_lengths or lane_lengths[lane] < 5:
            raise ValueError(f'Gecersiz olcum seridi: {lane}')
        for j, info in data.items():
            if j != 'K2' and lane in info['measurement_lanes']:
                raise ValueError(f'Olcum seridi cakismasi: {lane}')
        if lane not in data['K2']['measurement_lanes']:
            data['K2']['measurement_lanes'].append(lane)
    data['K2']['measurement_lanes'].sort()
    all_lanes = [l for info in data.values() for l in info['measurement_lanes']]
    if len(all_lanes) != len(set(all_lanes)) or any(l not in lane_lengths for l in all_lanes):
        raise ValueError('Olcum seridi kontrolu basarisiz.')
    return data


def flow_metrics(path):
    groups = {}
    for t in ET.parse(path).getroot().findall('tripinfo'):
        if float(t.get('arrival', '-1')) < 0 or t.get('vaporized', ''):
            continue
        groups.setdefault(t.get('id').rsplit('.', 1)[0], []).append(t)
    return {f: {'completed': len(ts),
                'mean_travel_s': round(statistics.mean(float(t.get('duration')) for t in ts), 2),
                'mean_wait_s': round(statistics.mean(float(t.get('waitingTime')) for t in ts), 2),
                'mean_depart_delay_s': round(statistics.mean(float(t.get('departDelay')) for t in ts), 2)}
            for f, ts in sorted(groups.items())}


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    source = BASE / 's1_normal.rou.xml'
    target = OUT / 's3_yan_yol_aday.rou.xml'
    offset = BASE / 'aydin_k2_offset45.add.xml'
    logics = ET.parse(offset).getroot().findall('tlLogic')
    if len(logics) != 1 or logics[0].attrib != {'id': '8228661656', 'programID': '0', 'offset': '45'} or len(logics[0]):
        raise RuntimeError('Offset dosyasi beklenen tek TLS degisikligini icermiyor.')
    counts = build_candidate(source, target)
    intersections = expanded_intersections()
    measurement_path = OUT / 'intersections_s3_measurement.json'
    measurement_path.write_text(json.dumps(intersections, indent=2), encoding='utf-8')
    print('Olcum seritleri:', {k: len(v['measurement_lanes']) for k, v in intersections.items()}, flush=True)
    baseline.OUT = OUT
    report = OUT / 's3_calibration_report.json'
    payload = {'complete': False, 'seed': SEED, 'burst_start_s': 605,
               'burst_end_exclusive_s': 900, 'extra_period_s': 6,
               's3_flow_counts': counts, 'measurement_file': measurement_path.name,
               'additional_k2_measurement_lanes': EXTRA_LANES, 'results': []}
    report.write_text(json.dumps(payload, indent=2), encoding='utf-8')
    for name, route, demand in [('s1_normal', source, 58), ('s3_yan_yol_aday', target, sum(counts.values()))]:
        print(f'\n===== {name.upper()} | SEED={SEED} | TALEP={demand} =====', flush=True)
        r = baseline.run(name, route, demand, intersections, SEED, offset)
        r['windows'] = window_metrics(OUT / f'{name}_junction_samples.csv')
        r['flow_metrics'] = flow_metrics(OUT / f'{name}_tripinfo.xml')
        r['pending_at_1200'] = demand - r['departed_at_1200']
        r['basic_checks_passed'] = (r['departed_at_3600'] == demand and r['arrived_at_3600'] == demand
            and r['completed_tripinfo_count'] == demand and r['teleport_starts'] == 0
            and r['collision_vehicle_step_count'] == 0)
        payload['results'].append(r)
        report.write_text(json.dumps(payload, indent=2), encoding='utf-8')
    s1, s3 = payload['results']
    payload['complete'] = True
    payload['all_basic_checks_passed'] = all(r['basic_checks_passed'] for r in payload['results'])
    payload['k2_burst_queue_increased'] = (s3['windows']['600-900']['K2']['max_lane_queue_m'] > s1['windows']['600-900']['K2']['max_lane_queue_m'])
    report.write_text(json.dumps(payload, indent=2), encoding='utf-8')
    print('\n===== S1 / S3 KARSILASTIRMASI =====')
    print('senaryo | tamamlanan/talep | seyahat(s) | bekleme(s) | giris gecikmesi(s) | kontrol')
    for r in payload['results']:
        print(f"{r['candidate']} | {r['arrived_at_3600']}/{r['demand']} | {r['mean_completed_travel_s']} | "
              f"{r['mean_completed_wait_s']} | {r['mean_completed_depart_delay_s']} | "
              f"{'OK' if r['basic_checks_passed'] else 'INCELE'}")
    print('\n===== ZAMAN PENCERELERI: MAKSIMUM SERIT KUYRUGU (m) =====')
    print('zaman | S1 K1/K2/K3 | S3 K1/K2/K3')
    for a, b in WINDOWS:
        key = f'{a}-{b}'
        cells = [' / '.join(str(r['windows'][key][j]['max_lane_queue_m']) for j in ('K1', 'K2', 'K3')) for r in payload['results']]
        print(f'{key} | {cells[0]} | {cells[1]}')
    print('\n===== K2 YAN YOL ARAC GRUPLARI =====')
    print(json.dumps({'S1_yan_k2': s1['flow_metrics'].get('yan_k2'),
        'S3_yan_k2': s3['flow_metrics'].get('yan_k2'),
        'S3_ek_yan_k2': s3['flow_metrics'].get('yogun_yan_k2')}, indent=2))
    print('K2 yogunluk penceresinde kuyruk artisi:', payload['k2_burst_queue_increased'])
    print('Rapor:', report)
    print('S3 adayi henuz kesinlesmedi; sonuclar incelenmeli.')


if __name__ == '__main__':
    main()
