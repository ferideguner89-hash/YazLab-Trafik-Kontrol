"""Synthetic control.events transport test. Never invokes SUMO."""
import json
import os
import time
from pathlib import Path
from uuid import uuid4
from confluent_kafka import Consumer, Producer, TopicPartition
from kontrol_olay_uretimi import build_event, event_key


def fixtures(run_id):
    events = []
    for seq, status in enumerate(('applied', 'rejected', 'expired', 'noop', 'failed'), 1):
        c = dict(command_id=str(uuid4()), run_id=run_id, scenario_id='S2', seed=42,
                 junction_id='K1', command_seq=seq, target_plan_id='k1_ana_yol_aday10',
                 source_simulation_time=625, source_produced_at_utc='2026-12-10T12:00:00.000Z',
                 decision_at_utc='2026-12-10T12:00:00.300Z', valid_until_simulation_time=630 if status=='expired' else 745)
        previous = c['target_plan_id'] if status=='noop' else 'fixed_offset45'
        o = dict(command_id=c['command_id'], junction_id='K1', target_plan_id=c['target_plan_id'],
                 previous_plan_id=previous, active_plan_id=c['target_plan_id'] if status=='applied' else previous,
                 received_simulation_time=626, event_simulation_time=631,
                 applied_simulation_time=631 if status=='applied' else None,
                 changed_tls_ids=['1522241730','2235026743','8228661646'] if status=='applied' else [],
                 status=status, reason='transport_test_only_'+status)
        e = build_event(c,o,'2026-12-10T12:00:00.400Z','2026-12-10T12:00:05.400Z')
        if status=='applied':
            if e['safe_switch_wait_sim_s']!=5 or abs(e['end_to_end_latency_ms']-5400)>1e-6:
                raise RuntimeError('Latency mismatch')
        elif any(e[k] is not None for k in ('applied_simulation_time','applied_at_utc','safe_switch_wait_sim_s','end_to_end_latency_ms')):
            raise RuntimeError('Unexpected application fields')
        events.append(e)
    return events


def main():
    run_id=str(uuid4()); topic='control.events'
    bootstrap=os.getenv('KAFKA_BOOTSTRAP_SERVERS','localhost:9092')
    events=fixtures(run_id)
    payloads=[json.dumps(e,allow_nan=False,sort_keys=True).encode() for e in events]
    keys=[event_key(e).encode() for e in events]
    consumer=Consumer({'bootstrap.servers':bootstrap,'group.id':'event-test-'+run_id,
                       'enable.auto.commit':False,'enable.auto.offset.store':False,
                       'auto.offset.reset':'error','allow.auto.create.topics':False})
    producer=Producer({'bootstrap.servers':bootstrap,'enable.idempotence':True,'acks':'all',
                       'message.timeout.ms':10000,'allow.auto.create.topics':False})
    delivered={}; errors=[]; results=[]
    def ack(i,err,msg):
        if err is not None: errors.append(str(err))
        else: delivered[i]=(msg.partition(),msg.offset())
    try:
        tm=consumer.list_topics(timeout=10).topics.get(topic)
        if tm is None or tm.error or len(tm.partitions)!=3: raise RuntimeError('Topic metadata error')
        assignments=[]
        for p in sorted(tm.partitions):
            _,high=consumer.get_watermark_offsets(TopicPartition(topic,p),timeout=10,cached=False)
            assignments.append(TopicPartition(topic,p,high))
        consumer.assign(assignments)
        print('Test run ID:',run_id,flush=True)
        for i,payload in enumerate(payloads):
            producer.produce(topic,key=keys[i],value=payload,headers=[('test_only',b'true')],on_delivery=lambda err,msg,i=i:ack(i,err,msg))
        if producer.flush(15) or errors or len(delivered)!=len(events): raise RuntimeError(f'Delivery error: {errors}')
        positions=[delivered[i] for i in range(len(events))]
        if len(set(positions))!=len(events) or len({p for p,_ in positions})!=1 or positions!=sorted(positions): raise RuntimeError('Delivery order mismatch')
        deadline=time.monotonic()+30
        while len(results)<len(events):
            if time.monotonic()>=deadline: raise TimeoutError('Missing test events')
            msg=consumer.poll(1)
            if msg is None: continue
            if msg.error(): raise RuntimeError(str(msg.error()))
            pos=(msg.partition(),msg.offset())
            if pos not in positions: continue
            i=len(results)
            if pos!=positions[i] or msg.key()!=keys[i] or msg.value()!=payloads[i] or json.loads(msg.value())!=events[i] or ('test_only',b'true') not in (msg.headers() or []):
                raise RuntimeError('Event order/key/content/header mismatch')
            results.append(dict(partition=pos[0],offset=pos[1],**events[i]))
            print(f'{i+1}: {events[i]["status"]} / verified',flush=True)
    finally:
        consumer.close()
    folder=Path(__file__).resolve().parent/'results'/'kafka_kontrol_olay'/run_id
    folder.mkdir(parents=True)
    path=folder/'report.json'
    path.write_text(json.dumps(dict(run_id=run_id,test_only=True,sent=len(delivered),received=len(results),sumo_modified=False,passed=True,results=results),indent=2),encoding='utf-8')
    print('Rapor:',path)
    print('KAFKA KONTROL OLAY TESTI BASARILI')


if __name__=='__main__':
    main()
