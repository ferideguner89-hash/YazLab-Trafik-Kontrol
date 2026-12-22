"""Offline medium-demand diagnostic telemetry; existing scenarios remain unchanged."""
import json
import uuid
from pathlib import Path
import ortak_olcum_test as common


def main():
    route = common.BASE / 'calibration_routes/s1_orta.rou.xml'
    common.require(route.is_file(), 'Orta talep rota dosyasi eksik')
    data, lengths = common.load_measurements()
    root = common.BASE / 'results/orta_kalibrasyon_telemetri' / str(uuid.uuid4())
    root.mkdir(parents=True, exist_ok=False)
    report = root / 'report.json'
    payload = {'complete': False, 'passed': False, 'not_final_scenario': True,
               'sample_interval_s': 5, 'duration_s': 3600, 'results': []}
    def save():
        report.write_text(json.dumps(payload, indent=2), encoding='utf-8')
    save()
    old = common.OUT, common.SEED
    try:
        for seed in (42, 43, 44):
            common.SEED = seed
            common.OUT = root / f'seed{seed}'
            common.OUT.mkdir()
            result = common.run('MEDIUM_TEST', route, 84, data, lengths)
            result['folder'] = f'seed{seed}'
            payload['results'].append(result)
            save()
            common.require(result['basic_checks_passed'], f'Seed {seed} temel kontrol basarisiz')
        payload['complete'] = payload['passed'] = True
        save()
        print('ORTA TALEP KALIBRASYON TELEMETRI BASARILI')
    finally:
        common.OUT, common.SEED = old
        print('Rapor:', report)


if __name__ == '__main__':
    main()

