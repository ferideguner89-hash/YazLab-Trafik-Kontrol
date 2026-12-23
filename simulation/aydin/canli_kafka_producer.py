"""Canli sabit plan Kafka Producer; olcum formulleri ortak_olcum_test ile ayni."""
import argparse
import os
import sys
import time
import json
import math
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from collections import Counter
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient
from ortak_olcum_test import BASE, INTERVAL, EPOCH, SCENARIOS, load_measurements, queue_extent, require, write_row


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--scenario', choices=SCENARIOS, default='S1')
    parser.add_argument('--seed', type=int, default=42)
    parser.add_argument('--duration', type=int, default=60)
    parser.add_argument('--pace', type=float, default=1.0, help='Simulasyon saniyesi / gercek saniye; 0 hizli mod')
    parser.add_argument('--run-id', type=uuid.UUID)
    parser.add_argument('--decision-group')
    args = parser.parse_args()

    if args.decision_group:
        require(args.duration % 30 == 0,
                'Synchronized duration must be a multiple of 30')
        require(args.pace > 0,
                'Synchronized pace must be positive')
    duration, pace, SEED, scenario = args.duration, args.pace, args.seed, args.scenario
    require(0 < duration <= 3600 and duration % INTERVAL == 0, 'Sure 5 katlari ve 3600 dahil olmali')
    require(math.isfinite(pace) and pace >= 0, 'Gecersiz pace')
    sys.path.append(os.path.join(os.environ['SUMO_HOME'], 'tools'))
    import traci
    data, net_lengths = load_measurements()
    route = BASE / SCENARIOS[scenario][0]
    require(route.is_file(), 'Rota eksik')
    run_id = str(args.run_id or uuid.uuid4())
    OUT = BASE / 'results' / 'canli_kafka' / run_id
    OUT.mkdir(parents=True)
    lane_name, signal_name = 'traffic.jsonl', 'signals.jsonl'
    trip, summary = OUT / 'tripinfo.xml', OUT / 'summary.xml'
    counts = {'traffic': 0, 'signals': 0}
    departed = arrived = teleports = collisions = 0
    maxima = {j: 0.0 for j in data}
    bootstrap = os.environ.get('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
    config = {'bootstrap.servers': bootstrap, 'security.protocol': 'PLAINTEXT'}
    metadata = AdminClient(config).list_topics(timeout=10)
    for topic in ('traffic.raw', 'signals.raw'):
        require(topic in metadata.topics and metadata.topics[topic].error is None and len(metadata.topics[topic].partitions) == 3, f'Topic gecersiz: {topic}')
    producer = Producer({**config, 'enable.idempotence': True, 'acks': 'all', 'message.timeout.ms': 10000, 'allow.auto.create.topics': False})
    delivered, errors = Counter(), []
    def ack(err, msg):
        if err is not None:
            errors.append(str(err))
        else:
            delivered[msg.topic()] += 1
    def publish(topic, record):
        key = f"{run_id}|{record['junction_id']}"
        producer.produce(topic, key=key.encode('utf-8'), value=json.dumps(record, ensure_ascii=False, allow_nan=False).encode('utf-8'), on_delivery=ack)
        producer.poll(0)
    print('Run ID:', run_id, flush=True)
    print('Rapor klasoru:', OUT, flush=True)
    barrier = None
    traci.start(['sumo', '-c', str(BASE / 'aydin_test.sumocfg'),
        '--route-files', str(route), '--additional-files', str(BASE / 'aydin_k2_offset45.add.xml'),
        '--begin', '0', '--end', str(duration), '--step-length', '1', '--seed', str(SEED),
        '--no-step-log', 'true', '--tripinfo-output', str(trip), '--summary-output', str(summary),
        '--tripinfo-output.write-unfinished', 'true'])
    try:
        if args.decision_group:
            from deney_senkronizasyonu import DecisionBarrier

            barrier = DecisionBarrier(
                bootstrap,
                args.decision_group,
                run_id,
                control_mode="fixed"
            )

        require(set(net_lengths) <= set(traci.lane.getIDList()), 'TraCI serit listesinde eksik var')
        available_tls = set(traci.trafficlight.getIDList())
        for j, info in data.items():
            require(set(info['tls_ids']) <= available_tls, f'{j}: TraCI TLS eksik')
            actual = {l for t in info['tls_ids'] for l in traci.trafficlight.getControlledLanes(t)}
            require(actual == set(info['controlled_lanes']), f'{j}: kontrol seritleri farkli')
        lengths = {l: traci.lane.getLength(l) for l in net_lengths}
        require(all(math.isclose(lengths[l], net_lengths[l], abs_tol=0.011) for l in lengths), 'Serit uzunlugu farkli')
        require(traci.trafficlight.getProgram('8228661656') == '0' and
                traci.trafficlight.getRedYellowGreenState('8228661656') == 'rrGG', 'Offset45 baslangici farkli')
        started = time.monotonic()
        with (OUT / lane_name).open('w', encoding='utf-8') as traffic, (OUT / signal_name).open('w', encoding='utf-8') as signals:
            for t in range(1, duration + 1):
                step_started = time.monotonic()
                traci.simulationStep()
                require(traci.simulation.getTime() == t, 'Simulasyon zamani farkli')
                departed += traci.simulation.getDepartedNumber()
                arrived += traci.simulation.getArrivedNumber()
                teleports += traci.simulation.getStartingTeleportNumber()
                collisions += traci.simulation.getCollidingVehiclesNumber()
                if pace > 0 and barrier is None:
                    time.sleep(max(0, started + t / pace - time.monotonic()))
                if t % INTERVAL == 0:
                    common = {'schema_version': 1, 'run_id': run_id, 'scenario_id': scenario,
                              'seed': SEED, 'control_mode': 'fixed', 'plan_id': 'fixed_offset45',
                              'produced_at_utc': datetime.now(timezone.utc).isoformat().replace('+00:00', 'Z'),
                              'simulation_time': t, 'event_time': (EPOCH + timedelta(seconds=t)).isoformat().replace('+00:00', 'Z')}
                    for j, info in data.items():
                        for l in info['measurement_lanes']:
                            n = traci.lane.getLastStepVehicleNumber(l)
                            h = traci.lane.getLastStepHaltingNumber(l)
                            speed = traci.lane.getLastStepMeanSpeed(l) if n else None
                            wait = traci.lane.getWaitingTime(l)
                            occ = traci.lane.getLastStepOccupancy(l)
                            length = lengths[l]
                            q = queue_extent(traci, l, length)
                            require(0 <= h <= n and wait >= 0 and (speed is None or speed >= 0)
                                    and 0 <= occ <= 1.000001, f'Gecersiz metrik: {scenario} {t} {l} occupancy={occ}')
                            record = {**common, 'junction_id': j, 'lane_id': l,
                                'vehicle_count': n, 'halting_count': h,
                                'mean_speed_mps': round(speed, 2) if speed is not None else None,
                                'waiting_time_s': round(wait, 2), 'occupancy_raw_ratio': round(occ, 6),
                                'occupancy_pct': round(occ * 100, 2), 'lane_length_m': round(length, 2), 'queue_extent_m': q}
                            publish("traffic.raw", record)
                            write_row(traffic, record)
                            counts['traffic'] += 1
                            maxima[j] = max(maxima[j], q)
                        for tls in info['tls_ids']:
                            record = {**common, 'junction_id': j, 'tls_id': tls,
                                'program_id': traci.trafficlight.getProgram(tls),
                                'phase_index': traci.trafficlight.getPhase(tls),
                                'signal_state': traci.trafficlight.getRedYellowGreenState(tls),
                                'remaining_phase_s': round(max(0.0, traci.trafficlight.getNextSwitch(tls) - t), 2)}
                            publish("signals.raw", record)
                            write_row(signals, record)
                            counts['signals'] += 1
                if t % INTERVAL == 0:
                    require(producer.flush(15) == 0 and not errors, f"Kafka teslimat hatasi: {errors}")
                if barrier is not None:
                    if t % 30 == 0:
                        barrier.wait_window(t)

                    time.sleep(max(
                        0, 1 / pace -
                        (time.monotonic() - step_started)
                    ))

                if t % INTERVAL == 0:
                    print(f't={t:4d} | giren={departed} | bitiren={arrived}', flush=True)
    finally:
        try:
            if barrier is not None:
                barrier.close()
        finally:
            traci.close()
    require(producer.flush(15) == 0 and not errors, f'Kafka teslimat hatasi: {errors}')
    expected = {'traffic.raw': duration // INTERVAL * sum(len(info['measurement_lanes']) for info in data.values()), 'signals.raw': duration // INTERVAL * sum(len(info['tls_ids']) for info in data.values())}
    require(dict(delivered) == expected and counts == {'traffic': expected['traffic.raw'], 'signals': expected['signals.raw']}, 'Mesaj sayisi farkli')
    require(teleports == collisions == 0, 'Simulasyon guvenlik kontrolu basarisiz')
    if duration == 3600:
        require(
            departed == arrived == SCENARIOS[scenario][1],
            'Vehicle completion mismatch'
        )

    report = {'run_id': run_id, 'scenario_id': scenario, 'seed': SEED, 'duration_s': duration, 'pace': pace, 'expected': expected, 'delivered': dict(delivered), 'departed': departed, 'arrived': arrived, 'teleport_starts': teleports, 'collision_vehicle_step_count': collisions, 'complete': True}
    report.update(
        synchronized=bool(args.decision_group),
        decision_group=args.decision_group
    )
    (OUT / 'report.json').write_text(json.dumps(report, indent=2), encoding='utf-8')
    print(json.dumps(report, indent=2), flush=True)
    print('CANLI KAFKA PRODUCER TESTI BASARILI')

if __name__ == '__main__':
    main()
