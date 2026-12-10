"""Read-only analysis of selected SUMO TLS, phases and scenario route movements."""
import json
import xml.etree.ElementTree as ET
from pathlib import Path

BASE = Path(__file__).resolve().parent
SCENARIOS = {'S1': 's1_normal.rou.xml', 'S2': 's2_ani_yogunluk.rou.xml',
             'S3': 's3_yan_yol_yogunlugu.rou.xml'}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def main():
    mapping = json.loads((BASE / 'intersections.json').read_text(encoding='utf-8'))
    net = ET.parse(BASE / 'aydin.net.xml').getroot()
    additional = ET.parse(BASE / 'aydin_k2_offset45.add.xml').getroot()
    tls_ids = [t for j in mapping.values() for t in j['tls_ids']]
    require(len(tls_ids) == len(set(tls_ids)) == 10, '10 benzersiz TLS bekleniyor')
    routes_by_scenario = {}
    flows_by_scenario = {}
    for scenario, filename in SCENARIOS.items():
        root = ET.parse(BASE / filename).getroot()
        routes_by_scenario[scenario] = {r.attrib['id']: r.attrib['edges'].split() for r in root.findall('route')}
        flows_by_scenario[scenario] = [dict(f.attrib) for f in root.findall('flow')]
        require(all(f['route'] in routes_by_scenario[scenario] for f in flows_by_scenario[scenario]), f'{scenario}: rota eksik')
    routes = routes_by_scenario['S1']
    require(len(routes) == 5, '5 rota bekleniyor')
    require(all(r == routes for r in routes_by_scenario.values()), 'Senaryolarin rota geometrileri farkli')
    route_pairs = {r: list(zip(edges, edges[1:])) for r, edges in routes.items()}
    lane_ids = {e.attrib['id']: {l.attrib['index']: l.attrib['id'] for l in e.findall('lane')} for e in net.findall('edge')}
    connections = net.findall('connection')
    all_pairs = {(c.attrib['from'], c.attrib['to']) for c in connections}
    require(all(p in all_pairs for pairs in route_pairs.values() for p in pairs), 'Agda rotaya ait baglanti eksik')
    overrides = {(x.attrib['id'], x.attrib['programID']): x for x in additional.findall('tlLogic')}
    require(set(overrides) == {('8228661656', '0')}, 'Beklenmeyen additional program')
    require(overrides[('8228661656', '0')].get('offset') == '45', 'Offset45 tanimi farkli')
    require(not list(overrides[('8228661656', '0')]), 'Additional fazlari degistiriyor')
    report = {'analysis_type': 'static_xml_only', 'control_mode': 'fixed', 'routes': routes,
              'scenario_flows': flows_by_scenario, 'junctions': {}, 'route_tls_movements': {r: [] for r in routes}}
    print('Rota kontrolu: OK | S1, S2, S3: 5 ortak rota')
    for junction, info in mapping.items():
        print(f'\n===== {junction} =====')
        report['junctions'][junction] = {}
        for tls in info['tls_ids']:
            programs = [p for p in net.findall('tlLogic') if p.get('id') == tls and p.get('programID') == '0']
            require(len(programs) == 1, f'{tls}: program 0 eksik veya tekrarlanmis')
            program = programs[0]
            require(program.get('type') == 'static', f'{tls}: statik program degil')
            phases = [{'phase_index': i, 'duration_s': float(p.attrib['duration']), 'state': p.attrib['state']} for i,p in enumerate(program.findall('phase'))]
            require([p['duration_s'] for p in phases] == [39, 6, 39, 6], f'{tls}: beklenmeyen faz sureleri')
            override = overrides.get((tls, '0'))
            offset = float(override.get('offset') if override is not None else program.get('offset', '0'))
            states = [p['state'] for p in phases]
            require(len(set(map(len, states))) == 1, f'{tls}: state uzunluklari farkli')
            movements = []
            for c in connections:
                if c.get('tl') != tls:
                    continue
                a,b = c.attrib['from'],c.attrib['to']
                idx = int(c.attrib['linkIndex'])
                require(0 <= idx < len(states[0]), f'{tls}: linkIndex gecersiz')
                green = [i for i,s in enumerate(states) if s[idx] in 'Gg']
                protected = [i for i,s in enumerate(states) if s[idx] == 'G']
                matches = [r for r,pairs in route_pairs.items() if (a,b) in pairs]
                m = {'link_index': idx, 'from_edge': a, 'to_edge': b,
                     'from_lane': lane_ids[a][c.attrib['fromLane']], 'to_lane': lane_ids[b][c.attrib['toLane']],
                     'via_lane': c.get('via'), 'direction': c.get('dir'),
                     'state_by_phase': [s[idx] for s in states], 'green_phases': green,
                     'protected_green_phases': protected, 'matching_route_ids': matches}
                movements.append(m)
                for r in matches:
                    report['route_tls_movements'][r].append({'junction_id': junction, 'tls_id': tls,
                        'route_edge_pair_index': route_pairs[r].index((a,b)), **m})
            movements.sort(key=lambda m:m['link_index'])
            require({m['link_index'] for m in movements} == set(range(len(states[0]))), f'{tls}: link kapsami eksik')
            report['junctions'][junction][tls] = {'program_id': '0', 'type': 'static', 'offset_s': offset,
                'cycle_s': sum(p['duration_s'] for p in phases), 'phases': phases, 'movements': movements}
            print(f'TLS {tls} | offset={offset:g} | cevrim=90')
            print('  ' + ' | '.join(f"P{p['phase_index']}:{p['duration_s']:g}s {p['state']}" for p in phases))
            for m in movements:
                if m['matching_route_ids']:
                    print(f"  Link {m['link_index']}: {m['from_lane']} -> {m['to_lane']} | yesil faz={m['green_phases']} | {', '.join(m['matching_route_ids'])}")
    for r, moves in report['route_tls_movements'].items():
        require(bool(moves), f'{r}: secili TLS hareketi yok')
        moves.sort(key=lambda m:(m['route_edge_pair_index'],m['tls_id'],m['link_index']))
    report['basic_checks_passed'] = True
    out = BASE / 'results' / 'sinyal_analizi' / 'sinyal_faz_raporu.json'
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding='utf-8')
    print('\n10 TLS ve 5 ortak rota kontrolu: BASARILI')
    print('Not: Rota eslesmesi olasi serit baglantisidir; arac bazli fiili gecis sayisi degildir.')
    print(f'Rapor: {out}')


if __name__ == '__main__':
    main()
