"""Scripted simultaneous three-junction test; no Kafka or density decisions."""
import json
import uuid
from pathlib import Path
from kontrol_komut_dogrulama import load_catalog, CommandValidator
from guvenli_plan_uygulama import SafePlanController, prepare_programs, require
from datetime import datetime, timezone

BASE=Path(__file__).resolve().parent

def main():
    import traci
    catalog=load_catalog(); run_id=str(uuid.uuid4()); out=BASE/'results'/'guvenli_plan_uygulama'/run_id; out.mkdir(parents=True)
    add=prepare_programs(BASE,out/'plans.add.xml',catalog)
    validator=CommandValidator(run_id,'S2',42,catalog)
    report={'run_id':run_id,'complete':False,'events':[]}; path=out/'report.json'
    def save(): path.write_text(json.dumps(report,indent=2),encoding='utf-8')
    save()
    traci.start(['sumo','-c',str(BASE/'aydin_test.sumocfg'),'--route-files',str(BASE/'s2_ani_yogunluk.rou.xml'),'--additional-files',str(add),'--begin','0','--end','3600','--step-length','1','--seed','42','--no-step-log','true','--tripinfo-output',str(out/'tripinfo.xml')])
    try:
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
        require(not ctrl.pending and all(p==catalog['initial_plan_id'] for p in ctrl.active.values()),'Final plan mismatch')
        for j in ctrl.active:
            events=[e for e in report['events'] if e['junction_id']==j]
            require([e['status'] for e in events]==['expired','applied','applied'],'Unexpected event sequence '+j)
            require([e['event_simulation_time'] for e in events]==[622,631,1531],'Unexpected event times '+j)
            require(not events[0]['changed_tls_ids'],'Expired command changed TLS')
        require(departed==arrived==108 and teleports==collisions==0,'Traffic safety/completion check failed')
        report.update(complete=True,passed=True,departed=departed,arrived=arrived,teleports=teleports,collisions=collisions,phase_transitions=ctrl.transitions,final_plans=ctrl.active); save()
    finally: traci.close()
    print('Rapor:',path); print('GUVENLI PLAN UYGULAMA TESTI BASARILI')

if __name__=='__main__': main()
