"""Real SUMO adaptive telemetry test with scripted commands; no Kafka."""
import json
import uuid
from pathlib import Path
from kontrol_komut_dogrulama import load_catalog, CommandValidator
from guvenli_plan_uygulama import SafePlanController, prepare_programs, require
from datetime import datetime, timezone
from ortak_olcum_test import load_measurements, write_row, INTERVAL
from adaptif_telemetri import snapshot
from collections import Counter
from contextlib import ExitStack

BASE=Path(__file__).resolve().parent

def main():
    import traci
    catalog=load_catalog(); run_id=str(uuid.uuid4()); out=BASE/'results'/'adaptif_telemetri_sumo'/run_id; out.mkdir(parents=True)
    add=prepare_programs(BASE,out/'plans.add.xml',catalog)
    validator=CommandValidator(run_id,'S2',42,catalog)
    report={'run_id':run_id,'complete':False,'events':[]}; path=out/'report.json'
    def save(): path.write_text(json.dumps(report,indent=2),encoding='utf-8')
    data,lengths=load_measurements()
    counts=Counter(); plan_counts=Counter()
    save()
    traci.start(['sumo','-c',str(BASE/'aydin_test.sumocfg'),'--route-files',str(BASE/'s2_ani_yogunluk.rou.xml'),'--additional-files',str(add),'--begin','0','--end','3600','--step-length','1','--seed','42','--no-step-log','true','--tripinfo-output',str(out/'tripinfo.xml')])
    try:
        with ExitStack() as stack:
            traffic=stack.enter_context((out/'traffic.jsonl').open('w',encoding='utf-8'))
            signals=stack.enter_context((out/'signals.jsonl').open('w',encoding='utf-8'))
            run_loop(traci,catalog,validator,report,save,data,lengths,counts,plan_counts,traffic,signals,run_id)
    finally: traci.close()
    print('Rapor:',path); print('ADAPTIF TELEMETRI SUMO TESTI BASARILI')

def run_loop(traci,catalog,validator,report,save,data,lengths,counts,plan_counts,traffic,signals,run_id):
        ctrl=SafePlanController(traci,catalog); departed=arrived=teleports=collisions=0
        for t in range(1,3601):
            traci.simulationStep(); require(traci.simulation.getTime()==t,'Time mismatch')
            departed+=traci.simulation.getDepartedNumber(); arrived+=traci.simulation.getArrivedNumber(); teleports+=traci.simulation.getStartingTeleportNumber(); collisions+=traci.simulation.getCollidingVehiclesNumber()
            if t in (620,626,1500):
                for j,info in catalog['junctions'].items():
                    target=catalog['initial_plan_id'] if t==1500 else next(p for p in info['plans'] if p!=catalog['initial_plan_id'])
                    now=datetime.now(timezone.utc).isoformat(); c=dict(schema_version=1,command_id=str(uuid.uuid4()),run_id=run_id,scenario_id='S2',seed=42,junction_id=j,target_plan_id=target,command_seq={620:1,626:2,1500:3}[t],source_simulation_time=t//5*5,source_produced_at_utc=now,decision_at_utc=now,reason='scripted_test',valid_until_simulation_time=621 if t==620 else t+120)
                    v=validator.validate(json.dumps(c),f'{run_id}|{j}'.encode(),t,ctrl.active,ctrl.pending)
                    require(v.status=='accepted',str(v)); ctrl.enqueue(c,t)
            for e in ctrl.step(t):
                report['events'].append(e); print(t,e['junction_id'],e['status'],e['target_plan_id'],flush=True); save()
            if t % INTERVAL == 0:
                rows, sigs = snapshot(traci,data,lengths,catalog,ctrl.active,run_id,'S2',42,'adaptive',t)
                require(len(rows)==27 and len(sigs)==10,'Snapshot count mismatch')
                for j,info in data.items():
                    expected = next(p for p in catalog['junctions'][j]['plans'] if p!=catalog['initial_plan_id']) if 631<=t<1531 else catalog['initial_plan_id']
                    require(ctrl.active[j]==expected,'Unexpected active plan '+j)
                    for records,key,ids,file in ((rows,'lane_id',info['measurement_lanes'],traffic),(sigs,'tls_id',info['tls_ids'],signals)):
                        selected=[r for r in records if r['junction_id']==j]
                        require(len(selected)==len(ids) and {r[key] for r in selected}==set(ids),'Record identity mismatch')
                        for r in selected:
                            require(r['plan_id']==expected and r['control_mode']=='adaptive' and r['simulation_time']==t and r['run_id']==run_id,'Telemetry label mismatch')
                            write_row(file,r); counts[key]+=1; plan_counts[j+'|'+expected+'|'+key]+=1
                if t%300==0: print('Telemetry:',t,dict(counts),flush=True)
        require(dict(counts)=={'lane_id':19440,'tls_id':7200},'Total count mismatch')
        require(not ctrl.pending and all(p==catalog['initial_plan_id'] for p in ctrl.active.values()),'Final plan mismatch')
        for j in ctrl.active:
            events=[e for e in report['events'] if e['junction_id']==j]
            require([e['status'] for e in events]==['expired','applied','applied'],'Unexpected event sequence '+j)
            require([e['event_simulation_time'] for e in events]==[622,631,1531],'Unexpected event times '+j)
            require(not events[0]['changed_tls_ids'],'Expired command changed TLS')
        require(departed==arrived==108 and teleports==collisions==0,'Traffic safety/completion check failed')
        traffic.flush(); signals.flush()
        report.update(traffic_records=counts['lane_id'],signal_records=counts['tls_id'],plan_counts=dict(plan_counts),test_only=True,complete=True,passed=True,departed=departed,arrived=arrived,teleports=teleports,collisions=collisions,phase_transitions=ctrl.transitions,final_plans=ctrl.active); save()

if __name__=='__main__': main()
