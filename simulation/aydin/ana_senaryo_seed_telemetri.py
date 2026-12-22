"""Offline fixed-plan telemetry for S1-S3, seeds 43 and 44."""
import json
import uuid
import ortak_olcum_test as common


def main():
    scenarios = {'S1': ('s1_normal.rou.xml', 58),
                 'S2': ('s2_ani_yogunluk.rou.xml', 108),
                 'S3': ('s3_yan_yol_yogunlugu.rou.xml', 108)}
    common.require(common.SCENARIOS == scenarios, 'Ana senaryo tanimi farkli')
    common.require(common.END == 3600 and common.INTERVAL == 5, 'Olcum ayarlari farkli')
    for filename, _ in scenarios.values():
        common.require((common.BASE / filename).is_file(), f'Rota eksik: {filename}')
    data, lengths = common.load_measurements()
    root = common.BASE / 'results/ana_senaryo_seed_telemetri' / str(uuid.uuid4())
    root.mkdir(parents=True, exist_ok=False)
    report = root / 'report.json'
    payload = {'complete': False, 'passed': False, 'calibration_only': True,
               'sample_interval_s': 5, 'duration_s': 3600, 'results': []}
    def save():
        report.write_text(json.dumps(payload, indent=2), encoding='utf-8')
    save()
    old = common.OUT, common.SEED
    try:
        for seed in (43, 44):
            common.SEED = seed
            for scenario, (filename, demand) in scenarios.items():
                folder = f'seed{seed}/{scenario}'
                common.OUT = root / folder
                common.OUT.mkdir(parents=True)
                result = common.run(scenario, common.BASE / filename, demand, data, lengths)
                result['folder'] = folder
                payload['results'].append(result)
                save()
                common.require(result['basic_checks_passed'], f'{scenario} seed {seed} temel kontrol basarisiz')
        payload['complete'] = payload['passed'] = True
        save()
        print('ANA SENARYO SEED TELEMETRI BASARILI')
    finally:
        common.OUT, common.SEED = old
        print('Rapor:', report)


if __name__ == '__main__':
    main()
