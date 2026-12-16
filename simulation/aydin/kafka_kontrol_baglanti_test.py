"""Isolated Kafka command transport test; never changes SUMO or emits applied events."""
import json
import os
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from confluent_kafka import Consumer, Producer, TopicPartition
from kontrol_komut_dogrulama import CommandValidator, load_catalog


def main():
    run_id = str(uuid.uuid4())
    bootstrap = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
    topic = 'control.commands'
    catalog = load_catalog()
    validator = CommandValidator(run_id, 'S2', 42, catalog)
    active = {j: catalog['initial_plan_id'] for j in catalog['junctions']}
    pending = set()
    now = datetime.now(timezone.utc).isoformat().replace('+00:00', 'Z')
    key = f'{run_id}|K1'.encode()
    command = dict(schema_version=1, command_id=str(uuid.uuid4()), run_id=run_id,
                   scenario_id='S2', seed=42, junction_id='K1',
                   target_plan_id='k1_ana_yol_aday10', command_seq=1,
                   source_simulation_time=625, source_produced_at_utc=now,
                   decision_at_utc=now, reason='transport_test_only',
                   valid_until_simulation_time=745)
    cases = [(command, 'accepted', 'validated'),
             (command, 'rejected', 'duplicate_command'),
             ({**command, 'command_id':str(uuid.uuid4()), 'command_seq':2,
               'target_plan_id':'k2_yan_yol_aday10'}, 'rejected', 'unknown_plan'),
             ({**command, 'command_id':str(uuid.uuid4()), 'command_seq':3,
               'valid_until_simulation_time':625}, 'expired', 'validity_elapsed')]
    payloads = [json.dumps(c, allow_nan=False).encode() for c, _, _ in cases]
    consumer = Consumer({'bootstrap.servers':bootstrap, 'group.id':'control-test-'+run_id,
                         'enable.auto.commit':False, 'enable.auto.offset.store':False,
                         'auto.offset.reset':'error', 'allow.auto.create.topics':False})
    producer = Producer({'bootstrap.servers':bootstrap, 'enable.idempotence':True,
                         'acks':'all', 'message.timeout.ms':10000, 'allow.auto.create.topics':False})
    delivered, errors, results = [], [], []
    def ack(err, msg):
        if err is not None:
            errors.append(str(err))
        else:
            delivered.append((msg.partition(), msg.offset()))
    try:
        metadata = consumer.list_topics(timeout=10)
        for name in (topic, 'control.events'):
            tm = metadata.topics.get(name)
            if tm is None or tm.error or len(tm.partitions) != 3:
                raise RuntimeError('Topic metadata error: '+name)
        assignments = []
        for part in sorted(metadata.topics[topic].partitions):
            _, high = consumer.get_watermark_offsets(TopicPartition(topic, part), timeout=10, cached=False)
            assignments.append(TopicPartition(topic, part, high))
        consumer.assign(assignments)
        print('Test run ID:', run_id, flush=True)
        for payload in payloads:
            producer.produce(topic, key=key, value=payload, on_delivery=ack)
        if producer.flush(15) or errors or len(delivered) != len(cases):
            raise RuntimeError(f'Delivery error: {errors}')
        expected_offsets = set(delivered)
        if len(expected_offsets) != len(cases) or len({p for p, _ in delivered}) != 1:
            raise RuntimeError('Unexpected delivery partition/offset')
        deadline = time.monotonic()+30
        while len(results) < len(cases):
            if time.monotonic() >= deadline:
                raise TimeoutError('Test messages not received')
            msg = consumer.poll(1)
            if msg is None:
                continue
            if msg.error():
                raise RuntimeError(str(msg.error()))
            position = (msg.partition(), msg.offset())
            if position not in expected_offsets:
                continue
            i = len(results)
            if position != delivered[i] or msg.key() != key or msg.value() != payloads[i]:
                raise RuntimeError('Message order/key/content mismatch')
            verdict = validator.validate(msg.value(), msg.key(), 626, active, pending)
            _, status, reason = cases[i]
            if (verdict.status, verdict.reason) != (status, reason):
                raise RuntimeError(f'Unexpected verdict: {verdict}')
            if verdict.status == 'accepted':
                pending.add('K1')
            results.append(dict(partition=position[0], offset=position[1], status=status, reason=reason))
            expected_offsets.remove(position)
            print(f'{i+1}: {status} / {reason}', flush=True)
    finally:
        consumer.close()
    folder = Path(__file__).resolve().parent/'results'/'kafka_kontrol_baglanti'/run_id
    folder.mkdir(parents=True)
    report = dict(run_id=run_id, test_only=True, sent=len(delivered), received=len(results),
                  results=results, sumo_modified=False, control_events_published=0, passed=True)
    path = folder/'report.json'
    path.write_text(json.dumps(report, indent=2), encoding='utf-8')
    print('Rapor:', path)
    print('KAFKA KONTROL BAGLANTI TESTI BASARILI')


if __name__ == '__main__':
    main()
