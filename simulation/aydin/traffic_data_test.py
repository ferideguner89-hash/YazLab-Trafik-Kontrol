
import traci
import json

SIMULATION_DURATION = 600
SAMPLE_INTERVAL = 5

with open("intersections_measurement.json", "r", encoding="utf-8") as file:
    intersections = json.load(file)

traci.start([
    "sumo",
    "-c", "aydin_test.sumocfg",
    "--route-files", "aydin_test120.rou.xml",
    "--end", str(SIMULATION_DURATION),
    "--seed", "42",
    "--no-step-log", "true",
    "--tripinfo-output", "traffic_measurement_tripinfo.xml",
    "--summary-output", "traffic_measurement_summary.xml"
])

record_count = 0

try:
    with open("traffic_data_measurement.jsonl", "w", encoding="utf-8") as output:

        for step in range(SIMULATION_DURATION):

            traci.simulationStep()
            sim_time = traci.simulation.getTime()

            if (step + 1) % SAMPLE_INTERVAL != 0:
                continue

            for junction_id, info in intersections.items():

                total_vehicles = 0
                total_halting = 0

                for lane_id in info["measurement_lanes"]:

                    vehicle_count = traci.lane.getLastStepVehicleNumber(lane_id)
                    halting_count = traci.lane.getLastStepHaltingNumber(lane_id)
                    lane_length = traci.lane.getLength(lane_id)
                    occupancy = traci.lane.getLastStepOccupancy(lane_id)

                    data = {
                        "simulation_time": sim_time,
                        "junction_id": junction_id,
                        "lane_id": lane_id,
                        "vehicle_count": vehicle_count,
                        "halting_count": halting_count,
                        "mean_speed_mps": round(
                            traci.lane.getLastStepMeanSpeed(lane_id), 2
                        ) if vehicle_count > 0 else None,
                        "waiting_time_s": round(
                            traci.lane.getWaitingTime(lane_id), 2
                        ),
                        "occupancy_raw_ratio": round(occupancy, 6),
                        "occupancy_pct": round(
                            occupancy * 100, 2
                        ) if lane_length >= 5 else None,
                        "lane_length_m": round(lane_length, 2)
                    }

                    output.write(json.dumps(data) + "\n")

                    record_count += 1
                    total_vehicles += vehicle_count
                    total_halting += halting_count

                if (step + 1) % 60 == 0:
                    print(
                        f"Zaman: {sim_time} sn | "
                        f"Kavsak: {junction_id} | "
                        f"Arac: {total_vehicles} | "
                        f"Duran: {total_halting}"
                    )

    print("\nToplam veri kaydi:", record_count)
    print("traffic_data_measurement.jsonl olusturuldu.")
    print("Trafik verisi olcme testi tamamlandi.")

finally:
    traci.close()
