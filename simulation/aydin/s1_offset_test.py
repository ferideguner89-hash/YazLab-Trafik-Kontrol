"""58 araclik S1 adayi: iki sabit sinyal koordinasyonu deneyi."""
import csv
import json
import statistics
import xml.etree.ElementTree as ET
from pathlib import Path

BASE = Path(__file__).resolve().parent
OUT = BASE / 'results' / 's1_offset_comparison'
DEMAND_END = 1200
SIM_END = 3600
SEED = 42
SAMPLE = 5

def queue_extent(traci, lane, length):
    return min(length, max([0.0] + [length - traci.vehicle.getLanePosition(v) + traci.vehicle.getLength(v)
        for v in traci.lane.getLastStepVehicleIDs(lane) if traci.vehicle.getSpeed(v) < 0.1]))


def run(name, route_file, demand, intersections, additional=None):
    import traci
    trip = OUT / f'{name}_tripinfo.xml'
    summary = OUT / f'{name}_summary.xml'
    cmd = ['sumo', '-c', str(BASE / 'aydin_test.sumocfg'),
                 '--route-files', str(route_file), '--end', str(SIM_END), '--seed', str(SEED),
                 '--step-length', '1', '--no-step-log', 'true',
                 '--tripinfo-output', str(trip), '--summary-output', str(summary),
                 '--tripinfo-output.write-unfinished', 'true']
    if additional is not None:
        cmd.extend(['--additional-files', str(additional)])
    traci.start(cmd)
    departed = arrived = teleports = collision_involvements = 0
    arrived_at_end = departed_at_end = 0
    per_junction = {k: {'max_queue_m': 0.0, 'max_halting': 0, 'halting_samples': []} for k in intersections}
    completed_ids = set()
    tls_snapshot = {}
    try:
        tls = '8228661656'
        program = traci.trafficlight.getProgram(tls)
        logic = next(x for x in traci.trafficlight.getAllProgramLogics(tls) if x.programID == program)
        tls_snapshot = {'id': tls, 'program': program,
                        'initial_phase': traci.trafficlight.getPhase(tls),
                        'initial_state': traci.trafficlight.getRedYellowGreenState(tls),
                        'phases': [{'duration': x.duration, 'state': x.state} for x in logic.phases]}
        print('TLS:', json.dumps(tls_snapshot), flush=True)
        lengths = {l: traci.lane.getLength(l) for j in intersections.values() for l in j['measurement_lanes']}
        with (OUT / f'{name}_junction_samples.csv').open('w', newline='', encoding='utf-8') as out:
            writer = csv.writer(out)
            writer.writerow(['simulation_time_s', 'junction_id', 'vehicle_count', 'halting_count', 'max_lane_queue_m'])
            for t in range(1, SIM_END + 1):
                traci.simulationStep()
                departed += traci.simulation.getDepartedNumber()
                new_arrivals = traci.simulation.getArrivedIDList()
                completed_ids.update(new_arrivals)
                arrived += len(new_arrivals)
                teleports += traci.simulation.getStartingTeleportNumber()
                collision_involvements += traci.simulation.getCollidingVehiclesNumber()
                if t == DEMAND_END:
                    departed_at_end, arrived_at_end = departed, arrived
                if t % SAMPLE == 0:
                    for k, info in intersections.items():
                        lanes = info['measurement_lanes']
                        n = sum(traci.lane.getLastStepVehicleNumber(l) for l in lanes)
                        h = sum(traci.lane.getLastStepHaltingNumber(l) for l in lanes)
                        q = max(queue_extent(traci, l, lengths[l]) for l in lanes)
                        writer.writerow([t, k, n, h, round(q, 2)])
                        if t <= DEMAND_END:
                            j = per_junction[k]
                            j['max_queue_m'] = max(j['max_queue_m'], q)
                            j['max_halting'] = max(j['max_halting'], h)
                            j['halting_samples'].append(h)
                if t % 600 == 0:
                    print(f'  t={t:4d} | giren={departed} | bitiren={arrived}', flush=True)
    finally:
        traci.close()
    trips = [x for x in ET.parse(trip).getroot().findall('tripinfo') if x.get('id') in completed_ids]
    def avg(key):
        values = [float(x.get(key)) for x in trips if x.get(key) is not None]
        return round(statistics.mean(values), 2) if values else None
    result = {'candidate': name, 'seed': SEED, 'demand': demand, 'tls': tls_snapshot, 'offset_file': additional.name if additional else None, 'departed_at_1200': departed_at_end,
              'arrived_at_1200': arrived_at_end, 'departed_at_3600': departed, 'arrived_at_3600': arrived,
              'not_departed_at_3600': demand - departed, 'not_arrived_at_3600': demand - arrived,
              'teleport_starts': teleports, 'collision_vehicle_step_count': collision_involvements,
              'completed_tripinfo_count': len(trips), 'mean_completed_travel_s': avg('duration'),
              'mean_completed_wait_s': avg('waitingTime'), 'mean_completed_depart_delay_s': avg('departDelay'),
              'junctions_during_demand': {k: {'max_lane_queue_m': round(v['max_queue_m'], 2),
                  'max_halting': v['max_halting'], 'mean_halting': round(statistics.mean(v['halting_samples']), 2)}
                  for k, v in per_junction.items()}}
    print(json.dumps(result, indent=2), flush=True)
    return result


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    route = BASE / 'results' / 's1_calibration' / 's1_dusuk.rou.xml'
    offset = BASE / 'aydin_k2_offset45.add.xml'
    intersections = json.loads((BASE / 'intersections_measurement.json').read_text(encoding='utf-8'))
    for f in (route, offset):
        if not f.is_file():
            raise FileNotFoundError(f)
    # Use exactly the same demand file in both runs.
    results = []
    for name, additional in [('orijinal', None), ('offset45', offset)]:
        print(f'\n===== SABIT PLAN: {name} | talep=58 =====', flush=True)
        results.append(run(name, route, 58, intersections, additional))
        (OUT / 'offset_comparison_report.json').write_text(json.dumps(results, indent=2), encoding='utf-8')
    same_phases = results[0]['tls']['phases'] == results[1]['tls']['phases']
    print('Faz sureleri ve durumlari ayni:', same_phases)
    print('Rapor:', OUT / 'offset_comparison_report.json')
    if not same_phases:
        raise RuntimeError('Faz tanimlari degisti; karsilastirma kontrol edilmeli.')


if __name__ == '__main__':
    main()
