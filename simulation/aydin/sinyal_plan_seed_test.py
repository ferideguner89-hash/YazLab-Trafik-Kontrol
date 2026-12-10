"""Validate existing static signal candidates with seeds 43 and 44.
Reuses the original candidate screening implementation; no network changes.
"""
import json
from pathlib import Path
import sinyal_plan_aday_test as test

BASE = Path(__file__).resolve().parent
OUT = BASE / 'results' / 'sinyal_plan_seed'
OLD_REPORT = BASE / 'results' / 'sinyal_plan_aday' / 'sinyal_plan_aday_raporu.json'


def save(path, payload):
    tmp = path.with_suffix('.tmp')
    tmp.write_text(json.dumps(payload, indent=2), encoding='utf-8')
    tmp.replace(path)


def main():
    old = json.loads(OLD_REPORT.read_text(encoding='utf-8'))
    test.require(old['complete'] and old['all_basic_checks_passed'] and old['seed'] == 42 and old['duration_s'] == test.END,
                 'Seed 42 raporu eksik veya uyumsuz')
    expected = {(s,p) for s,(_,name,_) in test.CASES.items() for p in ('fixed_offset45',name)}
    test.require(len(old['results']) == 4 and {(r['scenario_id'],r['plan_id']) for r in old['results']} == expected,
                 'Seed 42 plan eslesmesi hatali')
    test.require(all(r['seed']==42 and r['basic_checks_passed'] for r in old['results']), 'Seed 42 sonuc kontrolu hatali')
    data, _ = test.load_measurements()
    programs = test.definitions()
    OUT.mkdir(parents=True,exist_ok=True)
    report = OUT / 'sinyal_plan_seed_raporu.json'
    payload = {'complete':False,'test_type':'static_candidate_seed_validation','duration_s':test.END,
               'seeds':[42,43,44], 'seed42_source':str(OLD_REPORT.relative_to(BASE)),
               'results':list(old['results']), 'comparisons':[]}
    save(report,payload)
    original_out, original_seed = test.OUT, test.SEED
    try:
        for seed in (43,44):
            test.SEED = seed
            test.OUT = OUT / f'seed{seed}'
            test.OUT.mkdir(parents=True,exist_ok=True)
            for scenario,(route,name,targets) in test.CASES.items():
                candidate = test.make_candidate(name,targets,programs)
                for plan,path,changes in [('fixed_offset45',BASE/'aydin_k2_offset45.add.xml',{}),(name,candidate,targets)]:
                    print(f'\n===== {scenario} | {plan} | SEED={seed} =====',flush=True)
                    result = test.run(scenario,plan,route,path,changes,data,programs)
                    reference = next(r for r in old['results'] if r['scenario_id']==scenario and r['plan_id']==plan)
                    test.require(result['active_programs']==reference['active_programs'], 'Seed 42 ile program tanimi uyusmuyor')
                    payload['results'].append(result)
                    save(report,payload)
    finally:
        test.OUT, test.SEED = original_out, original_seed
    print('\n===== 3 SEED KARSILASTIRMA =====')
    fields = ['mean_travel_s','mean_wait_s','mean_depart_delay_s','mean_travel_including_depart_delay_s']
    for scenario,(_,name,_) in test.CASES.items():
        for seed in payload['seeds']:
            a,b = [next(r for r in payload['results'] if r['scenario_id']==scenario and r['seed']==seed and r['plan_id']==plan) for plan in ('fixed_offset45',name)]
            row = {'scenario_id':scenario,'seed':seed,'candidate_plan_id':name,'checks_passed':a['basic_checks_passed'] and b['basic_checks_passed'],
                   'metrics':{f:{'fixed':a[f],'candidate':b[f],'reduction_pct':round(100*(a[f]-b[f])/a[f],2) if a[f] else None} for f in fields if a[f] is not None and b[f] is not None},
                   'junctions':{j:{'fixed':a['junctions_full_run'][j],'candidate':b['junctions_full_run'][j]} for j in data},
                   'flows':{f:{'fixed':a['flow_metrics'][f],'candidate':b['flow_metrics'][f]} for f in a['flow_metrics'].keys() & b['flow_metrics'].keys()}}
            payload['comparisons'].append(row)
            m=row['metrics'].get('mean_travel_including_depart_delay_s',{})
            print(f"{scenario} | seed={seed} | toplam seyahat: {m.get('fixed')} -> {m.get('candidate')} s | azalma=%{m.get('reduction_pct')} | {'OK' if row['checks_passed'] else 'INCELE'}")
    payload['complete']=True
    payload['all_basic_checks_passed']=all(r['basic_checks_passed'] for r in payload['results'])
    save(report,payload)
    print('Rapor:',report)


if __name__=='__main__':
    main()
