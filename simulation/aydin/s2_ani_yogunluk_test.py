"""S2 aday kalibrasyonu: S1 + K1_K2_K3 yonunde 50 ek arac.
Sabit offset45 plani; S1 ve S2 ayni seed ile karsilastirilir.
"""
import csv
import json
import statistics
import xml.etree.ElementTree as ET
from pathlib import Path

import s1_seed_test as baseline
import normal_senaryo_test as calibration

BASE = Path(__file__).resolve().parent
OUT = BASE / 'results' / 's2_calibration'
SEED = 42
WINDOWS = [(0, 600), (600, 900), (900, 1200), (1200, 1800), (1800, 3600)]


def flow_counts(root):
    counts = {}
    for f in root.findall('flow'):
        fid = f.attrib['id']
        if fid in counts:
            raise ValueError(f'Tekrarlanan flow ID: {fid}')
        counts[fid] = len(range(int(f.attrib['begin']), int(f.attrib['end']), int(f.attrib['period'])))
    return counts


def signature(root):
    return [(e.tag, dict(e.attrib)) for e in root]


def build_candidate(source, target):
    root = ET.parse(source).getroot()
    # S1 dosyasini daha once dogrulanmis ureticiyle karsilastir.
    vtype, routes = calibration.build_routes()
    old_out = calibration.OUT
    try:
        calibration.OUT = target.parent
        reference, count = calibration.write_routes(vtype, routes, 's2_s1_reference', 60, 200)
    finally:
        calibration.OUT = old_out
    if count != 58 or signature(root) != signature(ET.parse(reference).getroot()):
        raise ValueError('s1_normal.rou.xml dogrulanmis S1 tanimiyla ayni degil.')
    expected = {'ileri': 20, 'geri': 20, 'yan_k1': 6, 'yan_k2': 6, 'yan_k3': 6}
    if flow_counts(root) != expected:
        raise ValueError('S1 arac sayilari beklenenden farkli.')
    before = signature(root)
    extra = dict(root.find("flow[@id='ileri']").attrib)
    extra.update(id='ani_ileri', begin='605', end='900', period='6')
    ET.SubElement(root, 'flow', extra)
    if signature(root)[:-1] != before:
        raise RuntimeError('S1 tanimlari degisti.')
    counts = flow_counts(root)
    if counts != {**expected, 'ani_ileri': 50}:
        raise ValueError(f'Beklenmeyen S2 talebi: {counts}')
    ET.indent(root, space='  ')
    ET.ElementTree(root).write(target, encoding='utf-8', xml_declaration=True)
    return counts


def window_metrics(path):
    with path.open(encoding='utf-8', newline='') as f:
        rows = list(csv.DictReader(f))
    result = {}
    for start, end in WINDOWS:
        key = f'{start}-{end}'
        result[key] = {}
        for j in ('K1', 'K2', 'K3'):
            items = [r for r in rows if r['junction_id'] == j and start < int(r['simulation_time_s']) <= end]
            if len(items) != (end - start) // 5:
                raise RuntimeError(f'Eksik olcum: {key}, {j}')
            result[key][j] = {
                'max_lane_queue_m': max(float(r['max_lane_queue_m']) for r in items),
                'mean_halting': round(statistics.mean(int(r['halting_count']) for r in items), 2),
                'max_halting': max(int(r['halting_count']) for r in items),
            }
    return result


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    source = BASE / 's1_normal.rou.xml'
    target = OUT / 's2_ani_aday.rou.xml'
    offset = BASE / 'aydin_k2_offset45.add.xml'
    logics = ET.parse(offset).getroot().findall('tlLogic')
    if len(logics) != 1 or logics[0].attrib != {'id': '8228661656', 'programID': '0', 'offset': '45'} or len(logics[0]):
        raise RuntimeError('Offset dosyasi beklenen tek TLS degisikligini icermiyor.')
    counts = build_candidate(source, target)
    intersections = json.loads((BASE / 'intersections_measurement.json').read_text(encoding='utf-8'))
    baseline.OUT = OUT
    report = OUT / 's2_calibration_report.json'
    payload = {'complete': False, 'seed': SEED, 'burst_start_s': 605,
               'burst_end_exclusive_s': 900, 'extra_period_s': 6, 's2_flow_counts': counts, 'results': []}
    report.write_text(json.dumps(payload, indent=2), encoding='utf-8')
    for name, route, demand in [('s1_normal', source, 58), ('s2_ani_aday', target, sum(counts.values()))]:
        print(f'\n===== {name.upper()} | SEED={SEED} | TALEP={demand} =====', flush=True)
        r = baseline.run(name, route, demand, intersections, SEED, offset)
        r['windows'] = window_metrics(OUT / f'{name}_junction_samples.csv')
        payload['results'].append(r)
        report.write_text(json.dumps(payload, indent=2), encoding='utf-8')
    payload['complete'] = True
    report.write_text(json.dumps(payload, indent=2), encoding='utf-8')
    print('\n===== S1 / S2 KARSILASTIRMASI =====')
    print('senaryo | tamamlanan/talep | seyahat(s) | bekleme(s) | teleport | carpisan arac-adim')
    for r in payload['results']:
        print(f"{r['candidate']} | {r['arrived_at_3600']}/{r['demand']} | {r['mean_completed_travel_s']} | "
              f"{r['mean_completed_wait_s']} | {r['teleport_starts']} | {r['collision_vehicle_step_count']}")
    print('\n===== ZAMAN PENCERELERI: MAKSIMUM SERIT KUYRUGU (m) =====')
    print('zaman | S1 K1/K2/K3 | S2 K1/K2/K3')
    for a, b in WINDOWS:
        k = f'{a}-{b}'
        cells = [' / '.join(str(r['windows'][k][j]['max_lane_queue_m']) for j in ('K1', 'K2', 'K3')) for r in payload['results']]
        print(f'{k} | {cells[0]} | {cells[1]}')
    print('Rapor:', report)
    print('S2 adayi henuz kesinlesmedi; yogunluk ve toparlanma sonuclari incelenmeli.')


if __name__ == '__main__':
    main()
