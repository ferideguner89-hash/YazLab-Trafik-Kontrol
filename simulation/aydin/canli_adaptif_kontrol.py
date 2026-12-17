"""Live adaptive SUMO/Kafka runner. New run ID on every invocation."""
import argparse
import json
import math
import os
import sys
import time
import uuid
from collections import Counter
from contextlib import ExitStack
from ortak_olcum_test import BASE, SCENARIOS, load_measurements, require
from kontrol_komut_dogrulama import CommandValidator, load_catalog, canonical_uuid, utc
from kontrol_olay_uretimi import build_event, utc_now
from guvenli_plan_uygulama import SafePlanController, prepare_programs
from adaptif_telemetri import snapshot


def correlated(c, key, validator, received):
    try:
        return (type(c) is dict and canonical_uuid(c['command_id']) and
                (c['run_id'], c['scenario_id'], c['seed']) == (validator.run_id, validator.scenario_id, validator.seed)
                and c['junction_id'] in validator.catalog['junctions']
                and key == f"{c['run_id']}|{c['junction_id']}".encode()
                and type(c['seed']) is int and type(c['schema_version']) is int and c['schema_version']==1
                and type(c['command_seq']) is int and c['command_seq']>0
                and type(c['source_simulation_time']) is int and c['source_simulation_time']>=5
                and isinstance(c['target_plan_id'],str) and bool(c['target_plan_id'])
                and utc(c['source_produced_at_utc']) <= utc(c['decision_at_utc']) <= utc(received))
    except (KeyError, ValueError, TypeError, OverflowError):
        return False


def main():
    from confluent_kafka import Producer, Consumer, TopicPartition
    from confluent_kafka.admin import AdminClient
    p=argparse.ArgumentParser(); p.add_argument('--scenario',choices=SCENARIOS,default='S2'); p.add_argument('--seed',type=int,default=42); p.add_argument('--duration',type=int,default=60); p.add_argument('--pace',type=float,default=1); p.add_argument('--test-only',action='store_true'); a=p.parse_args()
    require(0<a.duration<=3600 and a.duration%5==0 and math.isfinite(a.pace) and a.pace>0,'Invalid duration/pace')
    sys.path.append(os.path.join(os.environ['SUMO_HOME'],'tools')); import traci
    catalog=load_catalog(); data,lengths=load_measurements(); run=str(uuid.uuid4()); out=BASE/'results'/'canli_adaptif'/run; out.mkdir(parents=True)
    report=dict(run_id=run,scenario_id=a.scenario,seed=a.seed,duration_s=a.duration,pace=a.pace,test_only=a.test_only,complete=False,passed=False)
    def save(): (out/'report.json').write_text(json.dumps(report,indent=2),encoding='utf-8')
    save(); add=prepare_programs(BASE,out/'plans.add.xml',catalog)
    config={'bootstrap.servers':os.getenv('KAFKA_BOOTSTRAP_SERVERS','localhost:9092'),'security.protocol':'PLAINTEXT'}
    topics=('traffic.raw','signals.raw','control.commands','control.events'); meta=AdminClient(config).list_topics(timeout=10)
    for topic in topics: require(topic in meta.topics and meta.topics[topic].error is None and len(meta.topics[topic].partitions)==3,'Invalid topic '+topic)
    producer=Producer({**config,'enable.idempotence':True,'acks':'all','message.timeout.ms':10000,'allow.auto.create.topics':False})
    consumer=Consumer({**config,'group.id':'simulation-'+run,'enable.auto.commit':False,'enable.auto.offset.store':False,'allow.auto.create.topics':False})
    counts=Counter(); delivered=Counter(); errors=[]; ignored=Counter(); pending_meta={}; stamps={}; started=False
    def ack(err,msg):
        if err: errors.append(str(err))
        else: delivered[msg.topic()]+=1
    try:
        parts=[]
        for i in sorted(meta.topics['control.commands'].partitions):
            tp=TopicPartition('control.commands',i); _,high=consumer.get_watermark_offsets(tp,timeout=10); parts.append(TopicPartition(tp.topic,i,high))
        consumer.assign(parts)
        traci.start(['sumo','-c',str(BASE/'aydin_test.sumocfg'),'--route-files',str(BASE/SCENARIOS[a.scenario][0]),'--additional-files',str(add),'--begin','0','--end',str(a.duration),'--step-length','1','--seed',str(a.seed),'--no-step-log','true','--tripinfo-output',str(out/'tripinfo.xml'),'--tripinfo-output.write-unfinished','true']); started=True
        ctrl=SafePlanController(traci,catalog); validator=CommandValidator(run,a.scenario,a.seed,catalog)
        print('Run ID:',run,flush=True); print('Rapor klasoru:',out,flush=True)
        with ExitStack() as stack:
            files={topic:stack.enter_context((out/name).open('w',encoding='utf-8')) for topic,name in [('traffic.raw','traffic.jsonl'),('signals.raw','signals.jsonl'),('control.events','events.jsonl')]}
            def publish(topic,row):
                raw=json.dumps(row,ensure_ascii=False,allow_nan=False); files[topic].write(raw+'\n'); files[topic].flush()
                producer.produce(topic,key=f"{run}|{row['junction_id']}".encode(),value=raw.encode(),headers=[('test_only',b'true')] if a.test_only else [],on_delivery=ack); counts[topic]+=1; producer.poll(0)
            def emit(c,e,received):
                if a.test_only: e={**e,'reason':'integration_test_only_'+e['reason']}
                row=build_event(c,e,received,utc_now()); publish('control.events',row); print('Event:',e['junction_id'],e['status'],e['event_simulation_time'],flush=True)
            def outcome(c,t,received,status,reason):
                j=c['junction_id']; return dict(command_id=c['command_id'],junction_id=j,target_plan_id=c['target_plan_id'],previous_plan_id=ctrl.active[j],active_plan_id=ctrl.active[j],received_simulation_time=received,event_simulation_time=t,changed_tls_ids=[],status=status,reason=reason)
            departed=arrived=teleports=collisions=0
            for t in range(1,a.duration+1):
                start=time.monotonic(); traci.simulationStep(); require(traci.simulation.getTime()==t,'Time mismatch')
                departed+=traci.simulation.getDepartedNumber(); arrived+=traci.simulation.getArrivedNumber(); teleports+=traci.simulation.getStartingTeleportNumber(); collisions+=traci.simulation.getCollidingVehiclesNumber()
                for _ in range(100):
                    msg=consumer.poll(0)
                    if msg is None: break
                    require(not msg.error(),str(msg.error())); received=utc_now()
                    try: c=json.loads(msg.value())
                    except (ValueError,TypeError,UnicodeError): ignored['malformed']+=1; continue
                    if not correlated(c,msg.key(),validator,received): ignored['uncorrelatable']+=1; continue
                    v=validator.validate(msg.value(),msg.key(),t,ctrl.active,ctrl.pending)
                    if v.status=='accepted' and stamps.get(c['source_simulation_time'])!=c['source_produced_at_utc']:
                        emit(c,outcome(c,t,t,'rejected','source_snapshot_mismatch'),received); continue
                    if v.status=='accepted': ctrl.enqueue(c,t); pending_meta[c['junction_id']]=(c,received)
                    else: emit(c,outcome(c,t,t,v.status,v.reason),received)
                try: events=ctrl.step(t)
                except Exception:
                    # Preserve completed outcomes even if a later junction fails.
                    for e in ctrl.completed_events:
                        c,received=pending_meta.pop(e['junction_id']); emit(c,e,received)
                    report['failure_programs']={}
                    for j,pid in ctrl.active.items():
                        for tls in ctrl.spec(j,pid):
                            try: report['failure_programs'][tls]=traci.trafficlight.getProgram(tls)
                            except Exception: report['failure_programs'][tls]=None
                    for j,(c,received) in pending_meta.items():
                        old=ctrl.spec(j,ctrl.active[j]); observed=report['failure_programs']
                        changed=sorted(tls for tls,spec in old.items() if observed[tls] is not None and observed[tls]!=spec['program_id'])
                        e=outcome(c,t,ctrl.pending[j][1],'failed','controller_fail_stop')
                        e.update(changed_tls_ids=changed,active_plan_id=None)
                        emit(c,e,received)
                    require(producer.flush(15)==0 and not errors,'Failure event delivery error')
                    raise
                for e in events:
                    c,received=pending_meta.pop(e['junction_id']); emit(c,e,received)
                if t%5==0:
                    rows,sigs=snapshot(traci,data,lengths,catalog,ctrl.active,run,a.scenario,a.seed,'adaptive',t); require(len(rows)==27 and len(sigs)==10,'Snapshot count')
                    stamps[t]=rows[0]['produced_at_utc']
                    for topic,records in [('traffic.raw',rows),('signals.raw',sigs)]:
                        for row in records: publish(topic,row)
                if t==a.duration:
                    for j,(c,received) in pending_meta.items():
                        r=ctrl.pending[j][1]; emit(c,outcome(c,t,r,'rejected','run_ended_before_application'),received)
                require(producer.flush(15)==0 and not errors,'Kafka delivery failure')
                if t%5==0: print('Telemetry:',t,dict(counts),flush=True)
                time.sleep(max(0,1/a.pace-(time.monotonic()-start)))
            require(counts['traffic.raw']==a.duration//5*27 and counts['signals.raw']==a.duration//5*10 and counts==delivered,'Delivery count mismatch')
            require(teleports==collisions==0,'Traffic safety failure')
            if a.duration==3600: require(departed==arrived==SCENARIOS[a.scenario][1],'Vehicle completion mismatch')
            report.update(complete=True,passed=True,departed=departed,arrived=arrived,teleports=teleports,collisions=collisions,phase_transitions=ctrl.transitions,final_plans=ctrl.active)
    except BaseException as exc:
        report.update(complete=False,passed=False,error=repr(exc)); raise
    finally:
        try:
            producer.flush(15); consumer.close()
            if started: traci.close()
        finally:
            report.update(sent=dict(counts),delivered=dict(delivered),ignored=dict(ignored),delivery_errors=errors); save()
    print('CANLI ADAPTIF KONTROL BASARILI',flush=True)

if __name__=='__main__': main()
