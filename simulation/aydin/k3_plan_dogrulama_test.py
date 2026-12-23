"""K3 adayinin 3 seed statik dogrulamasi ve zamanli dinamik gecis testi.
Nihai S1/S2/S3 rotalari ve onceki test dosyalari degismez.
"""
import json
from pathlib import Path
import k3_plan_aday_test as k3
import sinyal_plan_aday_test as static
import dinamik_plan_gecis_test as dynamic
from ortak_olcum_test import load_measurements, require

BASE = Path(__file__).resolve().parent
OUT = BASE / 'results' / 'k3_plan_dogrulama'
OLD = BASE / 'results' / 'k3_plan_aday' / 'k3_plan_aday_raporu.json'
PLANS = ('fixed_offset45', k3.PLAN)


def save(path, data):
    temp = path.with_suffix('.tmp')
    temp.write_text(json.dumps(data, indent=2), encoding='utf-8')
    temp.replace(path)


def main():
    old = json.loads(OLD.read_text(encoding='utf-8'))
    require(old['complete'] and old['all_basic_checks_passed'] and old['seed'] == 42
            and old['duration_s'] == 3600 and old['extra_demand'] == 50
            and old['not_final_scenario'] and old['target_phases'] == k3.TARGETS,
            'K3 seed 42 raporu uyumsuz')
    require(len(old['results']) == 2 and {r['plan_id'] for r in old['results']} == set(PLANS)
            and all(r['seed'] == 42 and r['scenario_id'] == k3.SCENARIO and r['basic_checks_passed'] for r in old['results']),
            'K3 seed 42 deneyleri uyumsuz')
    OUT.mkdir(parents=True, exist_ok=True)
    path = OUT / 'k3_plan_dogrulama_raporu.json'
    payload = {'complete': False, 'test_type': 'k3_diagnostic_validation', 'not_final_scenario': True,
               'seeds': [42, 43, 44], 'duration_s': 3600, 'seed42_source': str(OLD.relative_to(BASE)),
               'static_results': list(old['results']), 'comparisons': [], 'dynamic_result': None}
    save(path, payload)
    data, lengths = load_measurements()
    programs = static.definitions()
    route = k3.build_route(BASE / 's1_normal.rou.xml', OUT / 'k3_tanisal.rou.xml')
    old_static = static.OUT, static.SEED
    old_dynamic = dynamic.OUT, dynamic.SEED, dynamic.REQUESTS
    try:
        for seed in (43, 44):
            static.OUT = OUT / f'seed{seed}'
            static.OUT.mkdir(exist_ok=True)
            static.SEED = seed
            candidate = static.make_candidate(k3.PLAN, k3.TARGETS, programs)
            for name, add, targets in ((PLANS[0], BASE / 'aydin_k2_offset45.add.xml', {}),
                                       (PLANS[1], candidate, k3.TARGETS)):
                print(f'\n===== {k3.SCENARIO} | {name} | SEED={seed} =====', flush=True)
                r = static.run(k3.SCENARIO, name, route, add, targets, data, programs)
                ref = next(x for x in old['results'] if x['plan_id'] == name)
                require(r['active_programs'] == ref['active_programs'], 'Seed 42 program tanimi farkli')
                payload['static_results'].append(r)
                save(path, payload)
        for seed in payload['seeds']:
            a,b = [next(r for r in payload['static_results'] if r['seed'] == seed and r['plan_id'] == p) for p in PLANS]
            fields = ('mean_travel_s', 'mean_wait_s', 'mean_depart_delay_s', 'mean_travel_including_depart_delay_s')
            row = {'seed': seed, 'checks_passed': a['basic_checks_passed'] and b['basic_checks_passed'],
                   'metrics': {f: {'fixed': a[f], 'candidate': b[f], 'reduction_pct': round(100*(a[f]-b[f])/a[f],2) if a[f] else None} for f in fields},
                   'junctions': {j: {'fixed': a['junctions_full_run'][j], 'candidate': b['junctions_full_run'][j]} for j in data},
                   'flows': {f: {'fixed': a['flow_metrics'][f], 'candidate': b['flow_metrics'][f]} for f in a['flow_metrics']}}
            payload['comparisons'].append(row)
            print(f"Seed {seed}: bekleme {a['mean_wait_s']} -> {b['mean_wait_s']} sn | kontrol={row['checks_passed']}")
        save(path, payload)
        dynamic.OUT = OUT / 'dynamic_seed42'
        dynamic.OUT.mkdir(exist_ok=True)
        dynamic.SEED = 42
        dynamic.REQUESTS = (626,1500)
        print('\n===== K3 DINAMIK GECIS | SEED=42 =====', flush=True)
        result = dynamic.run(k3.SCENARIO, route, k3.PLAN, k3.TARGETS, data, lengths, programs)
        payload['dynamic_result'] = result
        payload['complete'] = True
        payload['all_basic_checks_passed'] = all(r['basic_checks_passed'] for r in payload['static_results']) and result['basic_checks_passed']
        save(path, payload)
        print(f"K3 dinamik: {result['arrived']}/108 | faz gecisi={result['phase_transition_count']} | kontrol={result['basic_checks_passed']}")
        print('Tum temel kontroller:', 'BASARILI' if payload['all_basic_checks_passed'] else 'INCELE')
        print('Rapor:', path)
    finally:
        static.OUT, static.SEED = old_static
        dynamic.OUT, dynamic.SEED, dynamic.REQUESTS = old_dynamic


if __name__ == '__main__':
    main()
