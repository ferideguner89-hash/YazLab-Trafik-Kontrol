"""Offline simultaneous demand diagnostic; no changes to main scenarios."""
import json
import math
import uuid
import xml.etree.ElementTree as ET
from copy import deepcopy
import ortak_olcum_test as common


def main():
    base = common.BASE
    roots = [ET.parse(base / name).getroot() for name in (
        's1_normal.rou.xml', 's2_ani_yogunluk.rou.xml', 's3_yan_yol_yogunlugu.rou.xml')]
    original = roots[0]
    def signature(node):
        return node.tag, dict(node.attrib)
    for other, extra_id in zip(roots[1:], ('ani_ileri', 'yogun_yan_k2')):
        extra = [n for n in other if n.tag == 'flow' and n.get('id') == extra_id]
        common.require(len(extra) == 1, 'Ek akis eksik veya tekrarli')
        common.require([signature(n) for n in other if n is not extra[0]] == [signature(n) for n in roots[0]], 'Temel rotalar farkli')
    combined = deepcopy(original)
    for other, extra_id in zip(roots[1:], ('ani_ileri', 'yogun_yan_k2')):
        combined.append(deepcopy(next(n for n in other if n.tag == 'flow' and n.get('id') == extra_id)))
    flows = combined.findall('flow')
    common.require(len({f.get('id') for f in flows}) == len(flows) == 7, 'Akis kimlikleri hatali')
    demand = sum(math.ceil((float(f.get('end')) - float(f.get('begin'))) / float(f.get('period'))) for f in flows)
    common.require(demand == 158, 'Talep farkli')
    data, lengths = common.load_measurements()
    root = base / 'results/multi_kalibrasyon_telemetri' / str(uuid.uuid4())
    root.mkdir(parents=True, exist_ok=False)
    route = root / 'multi_tanisal.rou.xml'
    ET.indent(combined, space='  ')
    ET.ElementTree(combined).write(route, encoding='utf-8', xml_declaration=True)
    report = root / 'report.json'
    payload = {'complete': False, 'passed': False, 'not_final_scenario': True,
               'sample_interval_s': common.INTERVAL, 'duration_s': common.END, 'results': []}
    def save():
        report.write_text(json.dumps(payload, indent=2), encoding='utf-8')
    save()
    old = common.OUT, common.SEED
    try:
        common.SEED = 42
        common.OUT = root / 'seed42'
        common.OUT.mkdir()
        result = common.run('MULTI_TEST', route, demand, data, lengths)
        result['folder'] = 'seed42'
        payload['results'].append(result)
        payload['complete'] = True
        payload['passed'] = result['basic_checks_passed']
        save()
        print('MULTI KALIBRASYON TELEMETRI ' + ('BASARILI' if payload['passed'] else 'INCELE'))
    finally:
        common.OUT, common.SEED = old
        print('Rapor:', report)


if __name__ == '__main__':
    main()
