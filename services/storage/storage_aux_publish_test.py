"""Synthetic isolated transport fixtures; not SUMO experiment results."""
import argparse
import json
import os
from uuid import uuid4
from storage_consumer import validate_record, DESTINATIONS


def fixtures():
    run = str(uuid4())
    signals = [dict(schema_version=1, run_id=run, scenario_id='S2', seed=42,
                    control_mode='adaptive', junction_id=j, plan_id='fixed_offset45',
                    simulation_time=30, event_time='2026-01-01T00:00:30Z',
                    produced_at_utc='2026-01-02T00:00:00Z', tls_id=tls,
                    program_id='0', phase_index=0, signal_state='GGrr', remaining_phase_s=9.0)
               for j, tls in [('K1','8228661646'),('K2','2235026471'),('K3','2033222259')]]
    command = str(uuid4())
    base = dict(schema_version=1, command_id=command, run_id=run, scenario_id='S2', seed=42,
                junction_id='K1', command_seq=1, previous_plan_id='fixed_offset45',
                target_plan_id='k1_ana_yol_aday10', active_plan_id='fixed_offset45',
                source_simulation_time=30, received_simulation_time=31, applied_simulation_time=None,
                source_produced_at_utc='2026-01-02T00:00:00Z', decision_at_utc='2026-01-02T00:00:00.300Z',
                received_at_utc='2026-01-02T00:00:00.400Z', applied_at_utc=None,
                event_at_utc='2026-01-02T00:00:00.400Z', safe_switch_wait_sim_s=None,
                end_to_end_latency_ms=None, changed_tls_ids=[])
    events = [dict(base, event_id=str(uuid4()), status='accepted', reason='test_accepted'),
              dict(base, event_id=str(uuid4()), status='applied', reason='test_cycle_boundary',
                   active_plan_id=base['target_plan_id'], applied_simulation_time=36,
                   applied_at_utc='2026-01-02T00:00:05.400Z', event_at_utc='2026-01-02T00:00:05.400Z',
                   safe_switch_wait_sim_s=5, end_to_end_latency_ms=5400.0,
                   changed_tls_ids=['8228661646','1522241730','2235026743']),
              dict(base, event_id=str(uuid4()), command_id=str(uuid4()), command_seq=2,
                   status='rejected', reason='test_rejected'),
              dict(base, event_id=str(uuid4()), command_id=str(uuid4()), command_seq=3,
                   status='failed', reason='test_partial_failure', active_plan_id=None,
                   changed_tls_ids=['8228661646'])]
    return {'signals': signals, 'events': events}


def main():
    p = argparse.ArgumentParser()
    p.add_argument('--validate-only', action='store_true')
    a = p.parse_args()
    rows = fixtures()
    for kind, records in rows.items():
        for row in records:
            validate_record(row, f"{row['run_id']}|{row['junction_id']}".encode(), kind)
        print(f'VALID {kind}={len(records)}', flush=True)
    if a.validate_only:
        return
    from confluent_kafka import Producer
    topics = {kind: os.environ[DESTINATIONS[kind][0]] for kind in rows}
    for kind, topic in topics.items():
        if not topic.startswith(f'storage.{kind}.test.'):
            raise ValueError('Isolated test topics required')
    producer = Producer({'bootstrap.servers': os.getenv('KAFKA_BOOTSTRAP_SERVERS','127.0.0.1:9092'),
                         'enable.idempotence': True, 'acks': 'all', 'message.timeout.ms': 15000,
                         'allow.auto.create.topics': False})
    for kind, records in rows.items():
        errors, delivered = [], []
        def ack(err, msg):
            if err is not None:
                errors.append(str(err))
            else:
                delivered.append(msg.offset())
        for row in records:
            producer.produce(topics[kind], key=f"{row['run_id']}|{row['junction_id']}".encode(),
                             value=json.dumps(row, allow_nan=False).encode(), on_delivery=ack)
            producer.poll(0)
        remaining = producer.flush(20)
        if remaining or errors or len(delivered) != len(records):
            raise RuntimeError(f'Publish failed: {kind} {errors} remaining={remaining}')
        print(f'PUBLISHED {kind}={len(delivered)} topic={topics[kind]}', flush=True)


if __name__ == '__main__':
    main()
