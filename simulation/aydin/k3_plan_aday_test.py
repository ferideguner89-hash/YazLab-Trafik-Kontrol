"""K3 yan yol planinin ayri tanisal testi (nihai S1/S2/S3 degismez)."""
import json
import math
import xml.etree.ElementTree as ET
from pathlib import Path
import sinyal_plan_aday_test as screening
from ortak_olcum_test import load_measurements, require

BASE = Path(__file__).resolve().parent
OUT = BASE / 'results' / 'k3_plan_aday'
PLAN = 'k3_yan_yol_aday10'
TARGETS = {'2033222259': 0}
SCENARIO = 'K3_TEST'


def build_route(source, destination):
    root = ET.parse(source).getroot()
    flows = root.findall('flow')
    require(len(flows) == 5, 'S1 bes temel akis icermeli')
    require(sum(math.ceil((float(f.get('end'))-float(f.get('begin')))/float(f.get('period'))) for f in flows) == 58,
            'S1 talebi 58 olmali')
    normal = next(f for f in flows if f.get('id') == 'yan_k3')
    require(normal.get('route') == 'K3_yan_K2_K1', 'K3 yan yol rotasi farkli')
    attrs = dict(normal.attrib)
    attrs.update(id='yogun_yan_k3', begin='605', end='900', period='6')
    ET.SubElement(root, 'flow', attrs)
    require(sum(math.ceil((float(f.get('end'))-float(f.get('begin')))/float(f.get('period'))) for f in root.findall('flow')) == 108,
            'Tanisal talep 108 olmali')
    ET.indent(root)
    ET.ElementTree(root).write(destination, encoding='utf-8', xml_declaration=True)
    return destination


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    report = OUT / 'k3_plan_aday_raporu.json'
    payload = {'complete': False, 'test_type': 'k3_diagnostic_static_screening',
               'not_final_scenario': True, 'seed': 42, 'duration_s': 3600,
               'extra_demand': 50, 'target_phases': TARGETS, 'results': []}
    def save():
        report.write_text(json.dumps(payload, indent=2), encoding='utf-8')
    save()
    data, _ = load_measurements()
    programs = screening.definitions()
    # Reuse the already tested measurement and simulation routine.
    screening.OUT = OUT
    screening.SEED = 42
    route = build_route(BASE / 's1_normal.rou.xml', OUT / 'k3_tanisal.rou.xml')
    candidate = screening.make_candidate(PLAN, TARGETS, programs)
    for name, additional, targets in [('fixed_offset45', BASE / 'aydin_k2_offset45.add.xml', {}),
                                       (PLAN, candidate, TARGETS)]:
        print(f'\n===== {SCENARIO} | {name} | SEED=42 =====', flush=True)
        r = screening.run(SCENARIO, name, route, additional, targets, data, programs)
        payload['results'].append(r)
        save()
    payload['complete'] = True
    payload['all_basic_checks_passed'] = all(r['basic_checks_passed'] for r in payload['results'])
    save()
    print('\n===== K3 TANISAL KARSILASTIRMA =====')
    for r in payload['results']:
        m = r['junctions_full_run']['K3']
        print(f"{r['plan_id']} | biten={r['arrived']}/108 | seyahat={r['mean_travel_s']} | bekleme={r['mean_wait_s']} | giris gecikmesi={r['mean_depart_delay_s']} | K3 max kuyruk={m['max_lane_queue_m']} | K3 ort duran={m['mean_halting']} | kontrol={r['basic_checks_passed']}")
        for f, v in r['flow_metrics'].items():
            print(f"  {f}: biten={v['completed']} bekleme={v['mean_wait_s']} giris gecikmesi={v['mean_depart_delay_s']}")
    print('Rapor:', report)


if __name__ == '__main__':
    main()
