"""S1 normal trafik talebi kalibrasyonu; mevcut sinyal programlari korunur."""
import csv
import json
import math
import statistics
import xml.etree.ElementTree as ET
from pathlib import Path

BASE = Path(__file__).resolve().parent
OUT = BASE / 'results' / 's1_calibration'
DEMAND_END = 1200
SIM_END = 3600
SEED = 42
SAMPLE = 5
CANDIDATES = [('dusuk', 60, 200), ('orta', 40, 150), ('yuksek', 30, 120)]


def build_routes():
    source = ET.parse(BASE / 'aydin_test120.rou.xml').getroot()
    vtype = source.find('vType')
    routes = {r.get('id'): r.get('edges').split() for r in source.findall('route')}
    f, b = routes['K1_K2_K3'], routes['K3_K2_K1']
    routes['K1_yan_K2_K3'] = ['1147640320#7', '1147640320#8', '1147640320#9'] + f[f.index('694421837#0'):]
    routes['K2_yan_K3'] = ['192776700#8', '192776700#9', '192776700#10'] + f[f.index('192776700#11'):]
    routes['K3_yan_K2_K1'] = ['59871343#5', '59871343#6', '59871343#7'] + b[b.index('192776702#1'):]
    net = ET.parse(BASE / 'aydin.net.xml').getroot()
    edges = {e.get('id'): e for e in net.findall('edge')}
    links = {(c.get('from'), c.get('to')) for c in net.findall('connection')}
    for rid, route in routes.items():
        for edge in route:
            if edge not in edges:
                raise ValueError(f'{rid}: olmayan edge {edge}')
        for a, b in zip(route, route[1:]):
            if (a, b) not in links:
                raise ValueError(f'{rid}: baglanti yok {a} -> {b}')
    return vtype, routes


def write_routes(vtype, routes, name, main_period, side_period):
    root = ET.Element('routes')
    root.append(ET.Element('vType', dict(vtype.attrib)))
    for rid, edges in routes.items():
        ET.SubElement(root, 'route', id=rid, edges=' '.join(edges))
    specs = [('ileri', 'K1_K2_K3', 0, main_period),
             ('geri', 'K3_K2_K1', 10, main_period),
             ('yan_k1', 'K1_yan_K2_K3', 20, side_period),
             ('yan_k2', 'K2_yan_K3', 30, side_period),
             ('yan_k3', 'K3_yan_K2_K1', 40, side_period)]
    total = 0
    for fid, rid, begin, period in specs:
        total += math.ceil((DEMAND_END - begin) / period)
        ET.SubElement(root, 'flow', id=fid, type=vtype.get('id'), route=rid,
                      begin=str(begin), end=str(DEMAND_END), period=str(period),
                      departLane='best', departSpeed='0')
    path = OUT / f's1_{name}.rou.xml'
    ET.indent(root, space='  ')
    ET.ElementTree(root).write(path, encoding='utf-8', xml_declaration=True)
    return path, total


def queue_extent(traci, lane, length):
    return min(length, max([0.0] + [length - traci.vehicle.getLanePosition(v) + traci.vehicle.getLength(v)
        for v in traci.lane.getLastStepVehicleIDs(lane) if traci.vehicle.getSpeed(v) < 0.1]))


def run(name, route_file, demand, intersections):
    import traci
    trip = OUT / f'{name}_tripinfo.xml'
    summary = OUT / f'{name}_summary.xml'
    traci.start(['sumo', '-c', str(BASE / 'aydin_test.sumocfg'),
                 '--route-files', str(route_file), '--end', str(SIM_END), '--seed', str(SEED),
                 '--step-length', '1', '--no-step-log', 'true',
                 '--tripinfo-output', str(trip), '--summary-output', str(summary),
                 '--tripinfo-output.write-unfinished', 'true'])
    departed = arrived = teleports = collision_involvements = 0
    arrived_at_end = departed_at_end = 0
    per_junction = {k: {'max_queue_m': 0.0, 'max_halting': 0, 'halting_samples': []} for k in intersections}
    completed_ids = set()
    try:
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
    result = {'candidate': name, 'seed': SEED, 'demand': demand, 'departed_at_1200': departed_at_end,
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
    vtype, routes = build_routes()
    intersections = json.loads((BASE / 'intersections_measurement.json').read_text(encoding='utf-8'))
    results = []
    for name, main_period, side_period in CANDIDATES:
        path, total = write_routes(vtype, routes, name, main_period, side_period)
        print(f'\n===== S1 ADAY: {name} | talep={total} =====', flush=True)
        results.append(run(name, path, total, intersections))
        (OUT / 'calibration_report.json').write_text(json.dumps(results, indent=2), encoding='utf-8')
    print('\nRapor:', OUT / 'calibration_report.json')
    print('Kalibrasyon tamamlandi. Adaylar henuz nihai normal senaryo degildir.')


if __name__ == '__main__':
    main()
