import json, zipfile
from pathlib import Path
import kalibrasyon_veri_dogrulama as v

BASE = Path(__file__).resolve().parent

def main(roots=None, dest=None):
    if roots is None:
        roots = v.resolve_roots()
    v.main(roots)
    dest = Path(dest) if dest is not None else BASE / 'results' / 'elif_ek_kalibrasyon_paketi_v1.zip'
    if dest.exists():
        raise FileExistsError(dest)
    files = []
    for folder, _ in roots:
        root = BASE / 'results' / folder
        report = root / 'report.json'
        files.append((report, folder + '/report.json'))
        for r in json.loads(report.read_text(encoding='utf-8'))['results']:
            for kind in ('traffic', 'signals'):
                p = root / r['folder'] / r[kind + '_file']
                files.append((p, folder + '/' + p.relative_to(root).as_posix()))
    for name in ('intersections_s3_measurement.json', 'veri_sozlesmesi_v1.md'):
        p = BASE / name
        if not p.is_file():
            raise FileNotFoundError(p)
        files.append((p, name))
    assert len(files) == 32 and len({n for _, n in files}) == 32
    tmp = dest.with_suffix('.tmp')
    with zipfile.ZipFile(tmp, 'x', compression=zipfile.ZIP_DEFLATED) as z:
        for p, name in files:
            z.write(p, name)
        z.writestr('paket_bilgisi.json', json.dumps({'purpose':'offline calibration only','runs':13,'traffic_records':252720,'signal_records':93600,'diagnostic_scenarios':['K3_TEST','MEDIUM_TEST','MULTI_TEST'],'main_scenarios':['S1','S2','S3'],'control_mode':'fixed','plan_id':'fixed_offset45','live_latency_measurement':False,'validation_passed':True}, indent=2))
    with zipfile.ZipFile(tmp) as z:
        if z.testzip() is not None or len(z.namelist()) != 33:
            raise RuntimeError('ZIP validation failed')
    tmp.rename(dest)
    print('ZIP PAKETI BASARILI | 33 dosya')
    print(dest)

if __name__ == '__main__':
    main(v.parse_roots())
