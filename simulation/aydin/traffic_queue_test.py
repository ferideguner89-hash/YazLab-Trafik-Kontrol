import json
from pathlib import Path
import traci

BASE = Path(__file__).resolve().parent
SIMULATION_DURATION = 600
SAMPLE_INTERVAL = 5
HALTING_SPEED = 0.1

with (BASE / 'intersections_measurement.json').open(encoding='utf-8') as file:
    intersections = json.load(file)


def queue_extent(lane_id, lane_length):
    # Distance from lane end to rear of the furthest stopped vehicle.
    # This is a lane-level estimate, not a continuous corridor queue.
    extent = 0.0
    for vehicle_id in traci.lane.getLastStepVehicleIDs(lane_id):
        if traci.vehicle.getSpeed(vehicle_id) < HALTING_SPEED:
            rear = (traci.vehicle.getLanePosition(vehicle_id)
                    - traci.vehicle.getLength(vehicle_id))
            extent = max(extent, lane_length - rear)
    return round(max(0.0, min(lane_length, extent)), 2)


traci.start([
    'sumo', '-c', str(BASE / 'aydin_test.sumocfg'),
    '--route-files', str(BASE / 'aydin_test120.rou.xml'),
    '--end', str(SIMULATION_DURATION), '--seed', '42',
    '--no-step-log', 'true',
    '--tripinfo-output', str(BASE / 'traffic_queue_tripinfo.xml'),
    '--summary-output', str(BASE / 'traffic_queue_summary.xml'),
    '--queue-output', str(BASE / 'traffic_queue_reference.xml'),
    '--queue-output.period', '5'
])

record_count = 0
try:
    with (BASE / 'traffic_data_queue.jsonl').open('w', encoding='utf-8') as output:
        for step in range(SIMULATION_DURATION):
            traci.simulationStep()
            if (step + 1) % SAMPLE_INTERVAL:
                continue
            sim_time = traci.simulation.getTime()
            for junction_id, info in intersections.items():
                total_vehicles = 0
                total_halting = 0
                max_queue = 0.0
                for lane_id in info['measurement_lanes']:
                    vehicle_count = traci.lane.getLastStepVehicleNumber(lane_id)
                    halting_count = traci.lane.getLastStepHaltingNumber(lane_id)
                    lane_length = traci.lane.getLength(lane_id)
                    occupancy = traci.lane.getLastStepOccupancy(lane_id)
                    queue_length = queue_extent(lane_id, lane_length)
                    data = {
                        'simulation_time': sim_time,
                        'junction_id': junction_id,
                        'lane_id': lane_id,
                        'vehicle_count': vehicle_count,
                        'halting_count': halting_count,
                        'mean_speed_mps': round(traci.lane.getLastStepMeanSpeed(lane_id), 2) if vehicle_count else None,
                        'waiting_time_s': round(traci.lane.getWaitingTime(lane_id), 2),
                        'occupancy_raw_ratio': round(occupancy, 6),
                        'occupancy_pct': round(occupancy * 100, 2) if lane_length >= 5 else None,
                        'lane_length_m': round(lane_length, 2),
                        'queue_extent_m': queue_length
                    }
                    output.write(json.dumps(data, allow_nan=False) + '\n')
                    record_count += 1
                    total_vehicles += vehicle_count
                    total_halting += halting_count
                    max_queue = max(max_queue, queue_length)
                if (step + 1) % 60 == 0:
                    print(f'Zaman: {sim_time} sn | Kavsak: {junction_id} | '
                          f'Arac: {total_vehicles} | Duran: {total_halting} | '
                          f'Maksimum serit kuyrugu: {max_queue:.2f} m')
    print('\nToplam veri kaydi:', record_count)
    print('traffic_data_queue.jsonl olusturuldu.')
finally:
    traci.close()
print('traffic_queue_reference.xml olusturuldu.')
