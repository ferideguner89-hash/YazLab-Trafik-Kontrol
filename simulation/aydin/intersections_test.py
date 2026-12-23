
import traci
import json

INTERSECTIONS = {
    "K1": [
        "1522241730",
        "2235026743",
        "8228661646",
        "8228661647"
    ],
    "K2": [
        "2235026471",
        "2235026474",
        "8228661655",
        "8228661656"
    ],
    "K3": [
        "12175778325",
        "2033222259"
    ]
}

traci.start([
    "sumo",
    "-c", "aydin_test.sumocfg",
    "--end", "60",
    "--no-step-log", "true",
    "--tripinfo-output", "intersections_tripinfo.xml",
    "--summary-output", "intersections_summary.xml"
])

try:
    available_tls = set(traci.trafficlight.getIDList())
    intersection_data = {}

    for junction_id, tls_ids in INTERSECTIONS.items():

        print("\n===== " + junction_id + " =====")

        all_lanes = set()

        for tls_id in tls_ids:

            if tls_id not in available_tls:
                raise ValueError("TLS bulunamadi: " + tls_id)

            lanes = sorted(set(
                traci.trafficlight.getControlledLanes(tls_id)
            ))

            all_lanes.update(lanes)

            print("TLS ID:", tls_id)
            print("Program:", traci.trafficlight.getProgram(tls_id))
            print("Faz:", traci.trafficlight.getPhase(tls_id))
            print("Sinyal:", traci.trafficlight.getRedYellowGreenState(tls_id))
            print("Seritler:", lanes)
            print()

        intersection_data[junction_id] = {
            "tls_ids": tls_ids,
            "controlled_lanes": sorted(all_lanes)
        }

        print("Benzersiz serit sayisi:", len(all_lanes))

    with open("intersections.json", "w", encoding="utf-8") as file:
        json.dump(intersection_data, file, indent=4)

    print("\nintersections.json olusturuldu.")
    print("Kavsak tanimlama testi basarili.")

finally:
    traci.close()
