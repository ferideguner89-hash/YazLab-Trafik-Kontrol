"""SUMO program switching at a natural cycle boundary, without Kafka.
Two scripted requests per scenario; not a density-based adaptive experiment.
"""
import json
import statistics
import xml.etree.ElementTree as ET
from pathlib import Path
from sinyal_plan_aday_test import CASES, DEFAULT, definitions
from ortak_olcum_test import load_measurements, queue_extent, require

BASE = Path(__file__).resolve().parent
OUT = BASE / 'results' / 'dinamik_plan_gecis'
END = 3600
SEED = 42
REQUESTS = (626, 1500)


def candidate_xml(programs, name, targets):
    root = ET.parse(BASE / 'aydin_k2_offset45.add.xml').getroot()
    require(len(root) == 1 and root[0].attrib == {'id':'8228661656','programID':'0','offset':'45'} and len(root[0]) == 0, 'Offset45 tanimi farkli')
    for tls, preferred in targets.items():
        original = programs[tls]
        phases = original.findall('phase')
        require(original.get('type') == 'static' and float(original.get('offset')) == 0 and [float(p.get('duration')) for p in phases] == DEFAULT, f'{tls}: referans farkli')
        durations = DEFAULT.copy()
        durations[preferred] += 10
        durations[2-preferred] -= 10
        logic = ET.SubElement(root, 'tlLogic', {'id':tls, 'programID':name,'offset':'0','type':'static'})
        for p,d in zip(phases,durations):
            ET.SubElement(logic,'phase',{**p.attrib,'duration':str(d)})
    path=OUT/f'{name}.add.xml'
    ET.indent(root)
    ET.ElementTree(root).write(path,encoding='utf-8',xml_declaration=True)
    return path


def run(scenario, route, name, targets, data, lengths, programs):
    import traci
    tl=traci.trafficlight
    add=candidate_xml(programs,name,targets)
    trip=OUT/f'{scenario.lower()}_tripinfo.xml'
    summary=OUT/f'{scenario.lower()}_summary.xml'
    tls_ids=[t for info in data.values() for t in info['tls_ids']]
    states={t:[p.get('state') for p in programs[t].findall('phase')] for t in tls_ids}
    expected={t:{'0':DEFAULT.copy()} for t in tls_ids}
    for tls,p in targets.items():
        v=DEFAULT.copy(); v[p]+=10; v[2-p]-=10
        expected[tls][name]=v
    traci.start(['sumo','-c',str(BASE/'aydin_test.sumocfg'),'--route-files',str(BASE/route),
                 '--additional-files',str(add),'--begin','0','--end',str(END),'--step-length','1',
                 '--seed',str(SEED),'--no-step-log','true','--tripinfo-output',str(trip),
                 '--summary-output',str(summary),'--tripinfo-output.write-unfinished','true'])
    events=[]; transitions=[]; pending=None; departed=arrived=teleports=collisions=0
    completed=set(); queues={j:0.0 for j in data}; halting={j:[] for j in data}
    try:
        # Both programs are loaded from XML. Force original program at t=0 only.
        for tls in targets:
            tl.setProgram(tls,'0')
            tl.setPhase(tls,0)
            tl.setPhaseDuration(tls,39)
        previous={}; starts={}; active={}
        for tls in tls_ids:
            logics={x.programID:x for x in tl.getAllProgramLogics(tls)}
            for pid,durations in expected[tls].items():
                require(pid in logics,f'{tls}: program eksik {pid}')
                require([p.duration for p in logics[pid].phases]==durations and [p.state for p in logics[pid].phases]==states[tls], f'{tls}: program icerigi farkli')
            phase=2 if tls=='8228661656' else 0
            require(tl.getProgram(tls)=='0' and tl.getPhase(tls)==phase and tl.getRedYellowGreenState(tls)==states[tls][phase] and tl.getNextSwitch(tls)==39, f'{tls}: referans baslangici farkli')
            previous[tls]=phase; starts[tls]=None; active[tls]='0'
        print('10 TLS sabit plan ile basladi; alternatif programlar yuklu: OK',flush=True)
        for t in range(1,END+1):
            traci.simulationStep()
            require(traci.simulation.getTime()==t,'Simulasyon zamani farkli')
            departed+=traci.simulation.getDepartedNumber()
            ids=traci.simulation.getArrivedIDList(); arrived+=len(ids); completed.update(ids)
            teleports+=traci.simulation.getStartingTeleportNumber(); collisions+=traci.simulation.getCollidingVehiclesNumber()
            wrapped=set()
            for tls in tls_ids:
                phase=tl.getPhase(tls)
                require(tl.getProgram(tls)==active[tls] and tl.getRedYellowGreenState(tls)==states[tls][phase],f'{tls} t={t}: beklenmeyen program/state')
                if phase!=previous[tls]:
                    old=previous[tls]
                    require(phase==(old+1)%4,f'{tls} t={t}: faz atlandi')
                    elapsed=None if starts[tls] is None else t-starts[tls]
                    if elapsed is not None:
                        require(elapsed==expected[tls][active[tls]][old],f'{tls} t={t}: faz {old} sure {elapsed} beklenen {expected[tls][active[tls]][old]}')
                    transitions.append({'tls_id':tls,'simulation_time':t,'from_phase':old,'to_phase':phase,'completed_phase_duration_s':elapsed,'program_id':active[tls]})
                    if old==3 and phase==0: wrapped.add(tls)
                    previous[tls]=phase; starts[tls]=t
            if t in REQUESTS:
                require(pending is None,'Onceki istek bitmedi')
                pending={'requested_at_s':t,'target_program_id':name if t==REQUESTS[0] else '0',
                         'phase_at_request':{tls:previous[tls] for tls in targets}}
                print(f't={t} | plan istegi: {pending["target_program_id"]} | fazlar={pending["phase_at_request"]}',flush=True)
            if pending is not None and set(targets)<=wrapped:
                pid=pending['target_program_id']; changes={}
                # All target TLS are at the same natural 3 -> 0 boundary.
                for tls in targets:
                    old_pid=active[tls]; before=tl.getRedYellowGreenState(tls)
                    old_remaining=tl.getNextSwitch(tls)-t
                    spent=expected[tls][old_pid][0]-old_remaining
                    require(0<=spent<=1,f'{tls}: cevrim baslangici gecmis')
                    new_remaining=expected[tls][pid][0]-spent
                    tl.setProgram(tls,pid)
                    require(tl.getPhase(tls)==0 and tl.getRedYellowGreenState(tls)==before,f'{tls}: program gecisinde state/faz degisti')
                    tl.setPhaseDuration(tls,new_remaining)
                    require(tl.getProgram(tls)==pid and abs(tl.getNextSwitch(tls)-t-new_remaining)<1e-6,f'{tls}: gecis suresi farkli')
                    active[tls]=pid
                    changes[tls]={'previous_program_id':old_pid,'program_id':pid,'phase_index':0,'state_before':before,'state_after':tl.getRedYellowGreenState(tls),'phase_elapsed_s':spent,'remaining_phase_s':new_remaining}
                events.append({**pending,'applied_at_s':t,'application_delay_sim_s':t-pending['requested_at_s'],'tls_changes':changes})
                print(f't={t} | plan uygulandi: {pid} | bekleme={t-pending["requested_at_s"]} simulasyon sn',flush=True)
                pending=None
            if t%5==0:
                for j,info in data.items():
                    lanes=info['measurement_lanes']
                    queues[j]=max(queues[j],max(queue_extent(traci,l,lengths[l]) for l in lanes))
                    halting[j].append(sum(traci.lane.getLastStepHaltingNumber(l) for l in lanes))
            if t%600==0: print(f't={t} | giren={departed} | bitiren={arrived}',flush=True)
        require(pending is None and len(events)==2 and all(active[t]=='0' for t in tls_ids),'Plan degisimi/geri donus eksik')
    finally:
        traci.close()
    trips=[x for x in ET.parse(trip).getroot().findall('tripinfo') if x.get('id') in completed]
    def mean(key): return round(statistics.mean(float(x.get(key)) for x in trips),2) if trips else None
    path=OUT/f'{scenario.lower()}_faz_gecisleri.jsonl'
    with path.open('w',encoding='utf-8') as f:
        for row in transitions: f.write(json.dumps(row)+'\n')
    return {'scenario_id':scenario,'seed':SEED,'demand':108,'departed':departed,'arrived':arrived,'completed_tripinfo_count':len(trips),
            'teleport_starts':teleports,'collision_vehicle_step_count':collisions,'mean_travel_s':mean('duration'),'mean_wait_s':mean('waitingTime'),
            'mean_depart_delay_s':mean('departDelay'),'max_lane_queue_m':queues,'mean_halting':{j:round(statistics.mean(v),3) for j,v in halting.items()},
            'phase_transition_count':len(transitions),'phase_transition_file':path.name,'events':events,'final_programs':active,
            'basic_checks_passed':departed==arrived==len(trips)==108 and teleports==collisions==0}


def main():
    data,lengths=load_measurements(); programs=definitions(); OUT.mkdir(parents=True,exist_ok=True)
    report=OUT/'dinamik_plan_gecis_raporu.json'
    payload={'complete':False,'test_type':'scripted_cycle_boundary_switch','duration_s':END,'results':[]}
    def save(): report.write_text(json.dumps(payload,indent=2),encoding='utf-8')
    save()
    for scenario,(route,name,targets) in CASES.items():
        print(f'\n===== {scenario} | {name} | SEED={SEED} =====',flush=True)
        result=run(scenario,route,name,targets,data,lengths,programs)
        payload['results'].append(result); save()
        print(f'{scenario}: {result["arrived"]}/108 | bekleme={result["mean_wait_s"]} | faz gecisi={result["phase_transition_count"]} | kontrol={result["basic_checks_passed"]}',flush=True)
    payload['complete']=True; payload['all_basic_checks_passed']=all(r['basic_checks_passed'] for r in payload['results']); save()
    print('Rapor:',report)

if __name__=='__main__': main()
