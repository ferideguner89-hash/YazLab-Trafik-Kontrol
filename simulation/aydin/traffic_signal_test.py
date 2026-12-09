"""K2: fixed-plan vs one-time green extension smoke test."""
from pathlib import Path
import math
import traci

BASE = Path(__file__).resolve().parent
TLS = '8228661656'
DURATION = 110
COMMAND_TIME = 20
EXTENSION = 5.0
EXPECTED_STATES = ['GGrr', 'yyrr', 'rrGG', 'rryy']


def check(condition, message):
    if not condition:
        raise RuntimeError(message)


def run(extend):
    name = 'uzatma' if extend else 'sabit'
    transitions = []
    applied = False
    print(f'\n===== {name.upper()} =====')
    traci.start([
        'sumo', '-c', str(BASE / 'aydin_test.sumocfg'),
        '--route-files', str(BASE / 'aydin_test120.rou.xml'),
        '--end', str(DURATION), '--seed', '42',
        '--no-step-log', 'true',
        '--tripinfo-output', str(BASE / f'signal_{name}_tripinfo.xml'),
        '--summary-output', str(BASE / f'signal_{name}_summary.xml'),
    ])
    try:
        check(TLS in traci.trafficlight.getIDList(), 'TLS bulunamadi')
        tl = traci.trafficlight
        program = tl.getProgram(TLS)
        check(program == '0', f'Beklenmeyen program: {program}')
        logic = next(p for p in tl.getAllProgramLogics(TLS) if p.programID == program)
        check([p.state for p in logic.phases] == EXPECTED_STATES, 'Faz plani farkli')
        check([p.duration for p in logic.phases] == [39, 6, 39, 6], 'Faz sureleri farkli')
        previous = (tl.getPhase(TLS), tl.getRedYellowGreenState(TLS))
        check(previous == (0, 'GGrr'), 'Baslangic fazi beklenenden farkli')
        print(f'TLS: {TLS} | Program: {program} | Baslangic: {previous}')
        while traci.simulation.getTime() < DURATION:
            traci.simulationStep()
            now = traci.simulation.getTime()
            current = (tl.getPhase(TLS), tl.getRedYellowGreenState(TLS))
            check(tl.getProgram(TLS) == program, 'Program degisti')
            if current != previous:
                transitions.append((now, *current))
                print(f'Zaman: {now:.0f} sn | Faz: {current[0]} | Sinyal: {current[1]}')
                previous = current
            if extend and not applied and now >= COMMAND_TIME:
                check(current == (0, 'GGrr'), 'Ilk yesil faz aktif degil')
                old_switch = tl.getNextSwitch(TLS)
                remaining = old_switch - now
                check(remaining > 0, 'Faz degisimine kalan sure pozitif degil')
                tl.setPhaseDuration(TLS, remaining + EXTENSION)
                new_switch = tl.getNextSwitch(TLS)
                check(math.isclose(new_switch, old_switch + EXTENSION, abs_tol=1e-6),
                      'Yeni gecis zamani beklenen degerde degil')
                check((tl.getPhase(TLS), tl.getRedYellowGreenState(TLS)) == current,
                      'Komut fazi veya sinyal durumunu degistirdi')
                applied = True
                print(f'KOMUT: {now:.0f} sn | Eski kalan: {remaining:.0f} sn | Yeni kalan: {remaining + EXTENSION:.0f} sn')
                print(f'Planlanan gecis: {old_switch:.0f} -> {new_switch:.0f} sn')
        check(not extend or applied, 'Uzatma komutu uygulanmadi')
    finally:
        traci.close()
    return transitions


def main():
    fixed = run(False)
    extended = run(True)
    expected = [(1, 'yyrr'), (2, 'rrGG'), (3, 'rryy'), (0, 'GGrr')]
    check([x[1:] for x in fixed] == expected, 'Sabit faz sirasi beklenenden farkli')
    check([x[1:] for x in extended] == expected, 'Uzatilan faz sirasi beklenenden farkli')
    print('\n===== KARSILASTIRMA =====')
    for a, b in zip(fixed, extended):
        delay = b[0] - a[0]
        print(f'Faz {a[1]} ({a[2]}): {a[0]:.0f} -> {b[0]:.0f} sn | Fark: {delay:.0f} sn')
        check(math.isclose(delay, EXTENSION, abs_tol=1e-6), 'Gecis farki 5 saniye degil')
    for run_log in (fixed, extended):
        for i in (0, 2):
            check(math.isclose(run_log[i+1][0] - run_log[i][0], 6, abs_tol=1e-6),
                  'Sari faz suresi 6 saniye degil')
    print('BASARILI: Ilk yesil 5 saniye uzatildi; faz sirasi ve sari sureleri korundu.')


if __name__ == '__main__':
    main()
