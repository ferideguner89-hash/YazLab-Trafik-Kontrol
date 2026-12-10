"""Ortak 27 serit ve 10 TLS icin sabit plan ornek veri testi.
Kafka baglantisi yoktur; JSONL dosyalari results/ortak_olcum altina yazilir.
"""
import json
import math
import uuid
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
from pathlib import Path

BASE = Path(__file__).resolve().parent
OUT = BASE / 'results' / 'ortak_olcum'
SEED = 42
END = 3600
INTERVAL = 5
EPOCH = datetime(2026, 1, 1, tzinfo=timezone.utc)
SCENARIOS = {'S1': ('s1_normal.rou.xml', 58),
             'S2': ('s2_ani_yogunluk.rou.xml', 108),
             'S3': ('s3_yan_yol_yogunlugu.rou.xml', 108)}


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def load_measurements():
    original = json.loads((BASE / 'intersections_measurement.json').read_text(encoding='utf-8'))
    data = json.loads((BASE / 'intersections_s3_measurement.json').read_text(encoding='utf-8'))
    require(set(data) == set(original) == {'K1', 'K2', 'K3'}, 'Kavsak tanimi farkli')
    for j, expected in {'K1': 12, 'K2': 9, 'K3': 6}.items():
        old = original[j]
        new = data[j]
        extra = {'192776700#8_0', '192776700#9_0'} if j == 'K2' else set()
        require(set(new['measurement_lanes']) == set(old['measurement_lanes']) | extra,
                f'{j}: olcum seritleri beklenenden farkli')
        require(len(new['measurement_lanes']) == expected, f'{j}: serit sayisi farkli')
        require(set(new['tls_ids']) == set(old['tls_ids']), f'{j}: TLS tanimi degisti')
        require(set(new['controlled_lanes']) == set(old['controlled_lanes']), f'{j}: kontrol seridi degisti')
    lanes = [l for j in data.values() for l in j['measurement_lanes']]
    tls = [t for j in data.values() for t in j['tls_ids']]
    require(len(lanes) == len(set(lanes)) == 27, '27 benzersiz serit gerekli')
    require(len(tls) == len(set(tls)) == 10, '10 benzersiz TLS gerekli')
    net = ET.parse(BASE / 'aydin.net.xml').getroot()
    lengths = {l.get('id'): float(l.get('length')) for e in net.findall('edge') for l in e.findall('lane')}
    require(all(l in lengths and lengths[l] >= 5 for l in lanes), 'Gecersiz veya kisa olcum seridi')
    require(set(tls) <= {p.get('id') for p in net.findall('tlLogic')}, 'Agda TLS eksik')
    print('Ortak olcum tanimi: OK | K1=12 K2=9 K3=6 | toplam=27 | TLS=10')
    return data, {l: lengths[l] for l in lanes}


def queue_extent(traci, lane, length):
    extent = 0.0
    for v in traci.lane.getLastStepVehicleIDs(lane):
        if traci.vehicle.getSpeed(v) < 0.1:
            extent = max(extent, length - traci.vehicle.getLanePosition(v) + traci.vehicle.getLength(v))
    return round(min(length, max(0.0, extent)), 2)


def write_row(file, record):
    file.write(json.dumps(record, ensure_ascii=False, allow_nan=False) + '\n')


def run(scenario, route, demand, data, net_lengths):
    import traci
    run_id = str(uuid.uuid4())
    lane_name = f'{scenario.lower()}_traffic.jsonl'
    signal_name = f'{scenario.lower()}_signals.jsonl'
    trip = OUT / f'{scenario.lower()}_tripinfo.xml'
    summary = OUT / f'{scenario.lower()}_summary.xml'
    counts = {'traffic': 0, 'signals': 0}
    departed = arrived = teleports = collisions = 0
    maxima = {j: 0.0 for j in data}
    print(f'\n===== {scenario} | SEED={SEED} | TALEP={demand} =====', flush=True)
    traci.start(['sumo', '-c', str(BASE / 'aydin_test.sumocfg'),
        '--route-files', str(route), '--additional-files', str(BASE / 'aydin_k2_offset45.add.xml'),
        '--begin', '0', '--end', str(END), '--step-length', '1', '--seed', str(SEED),
        '--no-step-log', 'true', '--tripinfo-output', str(trip), '--summary-output', str(summary),
        '--tripinfo-output.write-unfinished', 'true'])
    try:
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
        with (OUT / lane_name).open('w', encoding='utf-8') as traffic, (OUT / signal_name).open('w', encoding='utf-8') as signals:
            for t in range(1, END + 1):
                traci.simulationStep()
                require(traci.simulation.getTime() == t, 'Simulasyon zamani farkli')
                departed += traci.simulation.getDepartedNumber()
                arrived += traci.simulation.getArrivedNumber()
                teleports += traci.simulation.getStartingTeleportNumber()
                collisions += traci.simulation.getCollidingVehiclesNumber()
                if t % INTERVAL == 0:
                    common = {'schema_version': 1, 'run_id': run_id, 'scenario_id': scenario,
                              'seed': SEED, 'control_mode': 'fixed', 'plan_id': 'fixed_offset45',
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
                            write_row(traffic, record)
                            counts['traffic'] += 1
                            maxima[j] = max(maxima[j], q)
                        for tls in info['tls_ids']:
                            record = {**common, 'junction_id': j, 'tls_id': tls,
                                'program_id': traci.trafficlight.getProgram(tls),
                                'phase_index': traci.trafficlight.getPhase(tls),
                                'signal_state': traci.trafficlight.getRedYellowGreenState(tls),
                                'remaining_phase_s': round(max(0.0, traci.trafficlight.getNextSwitch(tls) - t), 2)}
                            write_row(signals, record)
                            counts['signals'] += 1
                if t % 600 == 0:
                    print(f't={t:4d} | giren={departed} | bitiren={arrived}', flush=True)
    finally:
        traci.close()
    require(counts == {'traffic': END // INTERVAL * 27, 'signals': END // INTERVAL * 10}, 'Kayit sayilari farkli')
    result = {'scenario_id': scenario, 'run_id': run_id, 'seed': SEED, 'demand': demand,
              'departed': departed, 'arrived': arrived, 'teleport_starts': teleports,
              'collision_vehicle_step_count': collisions, 'record_counts': counts,
              'max_lane_queue_m_full_run': maxima, 'traffic_file': lane_name, 'signals_file': signal_name,
              'basic_checks_passed': departed == arrived == demand and teleports == collisions == 0}
    print(json.dumps(result, indent=2), flush=True)
    return result


def main():
    data, lengths = load_measurements()
    for filename, demand in SCENARIOS.values():
        require((BASE / filename).is_file(), f'Rota dosyasi eksik: {filename}')
    OUT.mkdir(parents=True, exist_ok=True)
    report = OUT / 'ortak_olcum_report.json'
    payload = {'complete': False, 'sample_interval_s': INTERVAL, 'simulation_duration_s': END,
               'event_time_origin_utc': EPOCH.isoformat(), 'measurement_lane_counts': {j: len(x['measurement_lanes']) for j, x in data.items()},
               'results': []}
    report.write_text(json.dumps(payload, indent=2), encoding='utf-8')
    for scenario, (filename, demand) in SCENARIOS.items():
        payload['results'].append(run(scenario, BASE / filename, demand, data, lengths))
        report.write_text(json.dumps(payload, indent=2), encoding='utf-8')
    payload['complete'] = True
    payload['all_basic_checks_passed'] = all(r['basic_checks_passed'] for r in payload['results'])
    report.write_text(json.dumps(payload, indent=2), encoding='utf-8')
    print('\nTemel kontroller:', 'BASARILI' if payload['all_basic_checks_passed'] else 'INCELE')
    print('Rapor:', report)


if __name__ == '__main__':
    main()
