
import traci

# SUMO'yu Python üzerinden başlat
traci.start([
    "sumo",
    "-c", "aydin_test.sumocfg",
    "--end", "60",
    "--tripinfo-output", "traci_test_tripinfo.xml",
    "--summary-output", "traci_test_summary.xml"
])

try:
    print("TraCI baglantisi basarili!")
    print("SUMO surumu:", traci.getVersion())

    # Trafik isigi kontrolculerini listele
    tls_ids = traci.trafficlight.getIDList()

    print("Toplam TLS sayisi:", len(tls_ids))

    for tls_id in tls_ids:
        print("TLS ID:", tls_id)

    # Simulasyonu 60 adim ilerlet
    for step in range(60):
        traci.simulationStep()

        if (step + 1) % 10 == 0:
            print(
                "Zaman:", traci.simulation.getTime(),
                "| Aktif arac:", traci.vehicle.getIDCount()
            )

finally:
    traci.close()

print("Test tamamlandi.")
