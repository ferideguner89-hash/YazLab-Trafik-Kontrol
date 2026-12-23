"""S2/S3 sabit sinyal adaylarinin seed 42 ile on karsilastirmasi.
Nihai adaptif deney degildir. Ag/rota dosyalarini degistirmez.
"""
import json
import statistics
import xml.etree.ElementTree as ET
from pathlib import Path
from ortak_olcum_test import load_measurements, queue_extent, require

BASE = Path(__file__).resolve().parent
OUT = BASE / 'results' / 'sinyal_plan_aday'
SEED, END, SAMPLE = 42, 3600, 5
DEFAULT = [39, 6, 39, 6]
CASES = {
    'S2': ('s2_ani_yogunluk.rou.xml', 'k1_ana_yol_aday10',
           {'8228661646': 0, '1522241730': 2, '2235026743': 2}),
    'S3': ('s3_yan_yol_yogunlugu.rou.xml', 'k2_yan_yol_aday10',
           {'2235026471': 2}),
}


def definitions():
    root = ET.parse(BASE / 'aydin.net.xml').getroot()
    data = {}
    for p in root.findall('tlLogic'):
        if p.get('programID') == '0':
            data[p.get('id')] = p
    return data


def make_candidate(name, targets, programs):
    # Existing offset-only change is retained; new full programs get distinct IDs.
    root = ET.parse(BASE / 'aydin_k2_offset45.add.xml').getroot()
    require(len(root) == 1 and root[0].attrib == {'id':'8228661656','programID':'0','offset':'45'} and len(root[0]) == 0,
            'Offset45 dosyasi beklenenden farkli')
    for tls, preferred in targets.items():
        original = programs[tls]
        require(original.get('type') == 'static' and original.get('offset') == '0', f'{tls}: program farkli')
        phases = original.findall('phase')
        require([float(p.get('duration')) for p in phases] == DEFAULT, f'{tls}: sureler farkli')
        require(preferred in (0,2), 'Gecersiz hedef faz')
        durations = DEFAULT.copy()
        durations[preferred] += 10
        durations[2-preferred] -= 10
        logic = ET.SubElement(root, 'tlLogic', {'id':tls,'programID':name,'offset':'0','type':'static'})
        for p, duration in zip(phases, durations):
            ET.SubElement(logic, 'phase', {**p.attrib, 'duration':str(duration)})
    path = OUT / f'{name}.add.xml'
    ET.indent(root)
    ET.ElementTree(root).write(path, encoding='utf-8', xml_declaration=True)
    return path


def run(scenario, name, route, additional, targets, data, programs):
    import traci
    label = f'{scenario.lower()}_{name}'
    trip = OUT / f'{label}_tripinfo.xml'
    summary = OUT / f'{label}_summary.xml'
    traci.start(['sumo','-c',str(BASE/'aydin_test.sumocfg'), '--route-files',str(BASE/route),
        '--additional-files',str(additional),'--begin','0','--end',str(END),'--step-length','1',
        '--seed',str(SEED),'--no-step-log','true','--tripinfo-output',str(trip),
        '--summary-output',str(summary),'--tripinfo-output.write-unfinished','true'])
    departed = arrived = teleports = collisions = 0
    completed = set()
    pending1200 = None
    actual = {}
    metrics = {j:{'max_lane_queue_m':0.0,'max_halting':0,'halting_samples':[]} for j in data}
    try:
        for j, info in data.items():
            for tls in info['tls_ids']:
                expected = DEFAULT.copy()
                pid = '0'
                if tls in targets:
                    expected[targets[tls]] += 10
                    expected[2-targets[tls]] -= 10
                    pid = name
                active = traci.trafficlight.getProgram(tls)
                require(active == pid, f'{tls}: aktif program {active}, beklenen {pid}')
                logic = next(x for x in traci.trafficlight.getAllProgramLogics(tls) if x.programID == active)
                states = [p.get('state') for p in programs[tls].findall('phase')]
                require([p.duration for p in logic.phases] == expected, f'{tls}: sureler farkli')
                require([p.state for p in logic.phases] == states, f'{tls}: state degismis')
                initial = 2 if tls == '8228661656' else 0
                require(traci.trafficlight.getPhase(tls) == initial, f'{tls}: baslangic fazi farkli')
                require(traci.trafficlight.getRedYellowGreenState(tls) == states[initial], f'{tls}: baslangic state farkli')
                require(abs(traci.trafficlight.getNextSwitch(tls) - expected[initial]) < 1e-6, f'{tls}: ilk gecis zamani farkli')
                actual[tls] = {'program_id':active,'initial_phase':initial,'durations_s':expected,'states':states}
        lengths = {l:traci.lane.getLength(l) for info in data.values() for l in info['measurement_lanes']}
        print('10 TLS aktif program, sure, durum ve baslangic kontrolu: OK', flush=True)
        for t in range(1,END+1):
            traci.simulationStep()
            departed += traci.simulation.getDepartedNumber()
            ids = traci.simulation.getArrivedIDList()
            arrived += len(ids)
            completed.update(ids)
            teleports += traci.simulation.getStartingTeleportNumber()
            collisions += traci.simulation.getCollidingVehiclesNumber()
            if t == 1200:
                pending1200 = 108-departed
            if t % SAMPLE == 0:
                for j, info in data.items():
                    lanes = info['measurement_lanes']
                    q = max(queue_extent(traci,l,lengths[l]) for l in lanes)
                    h = sum(traci.lane.getLastStepHaltingNumber(l) for l in lanes)
                    m = metrics[j]
                    m['max_lane_queue_m'] = max(m['max_lane_queue_m'],q)
                    m['max_halting'] = max(m['max_halting'],h)
                    m['halting_samples'].append(h)
            if t % 600 == 0:
                print(f't={t:4d} | giren={departed} | bitiren={arrived}', flush=True)
    finally:
        traci.close()
    trips = [x for x in ET.parse(trip).getroot().findall('tripinfo') if x.get('id') in completed]
    def avg(key):
        return round(statistics.mean(float(x.get(key)) for x in trips),2) if trips else None
    for m in metrics.values():
        m['mean_halting'] = round(statistics.mean(m.pop('halting_samples')), 3)
    flows = {}
    for f in sorted({x.get('id').rsplit('.',1)[0] for x in trips}):
        a = [x for x in trips if x.get('id').rsplit('.',1)[0] == f]
        flows[f] = {'completed':len(a), 'mean_wait_s':round(statistics.mean(float(x.get('waitingTime')) for x in a),2),
                    'mean_depart_delay_s':round(statistics.mean(float(x.get('departDelay')) for x in a),2)}
    result = {'scenario_id':scenario,'plan_id':name,'seed':SEED,'demand':108,'departed':departed,'arrived':arrived,
              'completed_tripinfo_count':len(trips),'pending_at_1200':pending1200,'teleport_starts':teleports,
              'collision_vehicle_step_count':collisions,'mean_travel_s':avg('duration'),'mean_wait_s':avg('waitingTime'),
              'mean_depart_delay_s':avg('departDelay'),'mean_travel_including_depart_delay_s':round(statistics.mean(float(x.get('duration'))+float(x.get('departDelay')) for x in trips),2) if trips else None,
              'junctions_full_run':metrics,'flow_metrics':flows,'active_programs':actual,
              'basic_checks_passed':departed==arrived==len(trips)==108 and teleports==collisions==0}
    return result


def main():
    data,_ = load_measurements()
    programs = definitions()
    OUT.mkdir(parents=True,exist_ok=True)
    report = OUT/'sinyal_plan_aday_raporu.json'
    payload = {'complete':False,'test_type':'static_candidate_screening','seed':SEED,'duration_s':END,'results':[]}
    def save():
        report.write_text(json.dumps(payload,indent=2),encoding='utf-8')
    save()
    for scenario,(route,name,targets) in CASES.items():
        require((BASE/route).is_file(), f'Rota dosyasi eksik: {route}')
        candidate = make_candidate(name,targets,programs)
        for plan,path,changes in [('fixed_offset45',BASE/'aydin_k2_offset45.add.xml',{}),(name,candidate,targets)]:
            print(f'\n===== {scenario} | {plan} | SEED={SEED} =====',flush=True)
            result=run(scenario,plan,route,path,changes,data,programs)
            payload['results'].append(result)
            save()
    payload['complete']=True
    payload['all_basic_checks_passed']=all(r['basic_checks_passed'] for r in payload['results'])
    save()
    print('\n===== KARSILASTIRMA =====')
    print('senaryo | plan | biten | seyahat(s) | bekleme(s) | giris gecikmesi(s) | toplam seyahat(s) | K1/K2/K3 max kuyruk(m) | kontrol')
    for r in payload['results']:
        q='/'.join(str(r['junctions_full_run'][j]['max_lane_queue_m']) for j in ('K1','K2','K3'))
        print(f"{r['scenario_id']} | {r['plan_id']} | {r['arrived']}/108 | {r['mean_travel_s']} | {r['mean_wait_s']} | {r['mean_depart_delay_s']} | {r['mean_travel_including_depart_delay_s']} | {q} | {'OK' if r['basic_checks_passed'] else 'INCELE'}")
    print('Rapor:',report)


if __name__=='__main__':
    main()
