import json, math, uuid
from pathlib import Path
from datetime import datetime, timedelta, timezone

BASE = Path(__file__).resolve().parent
ROOT_SPECS = [
('k3_kalibrasyon_telemetri', {( 'K3_TEST',s):108 for s in (42,43,44)}),
('orta_kalibrasyon_telemetri', {('MEDIUM_TEST',s):84 for s in (42,43,44)}),
('ana_senaryo_seed_telemetri', {(j,s):n for j,n in [('S1',58),('S2',108),('S3',108)] for s in (43,44)}),
('multi_kalibrasyon_telemetri', {('MULTI_TEST',42):158})]

def check(ok, msg):
    if not ok: raise ValueError(msg)


def is_uuid(value):
    try:
        return str(uuid.UUID(value)) == value
    except ValueError:
        return False


def resolve_roots(run_ids=None):
    if run_ids is not None and len(run_ids) != len(ROOT_SPECS):
        raise ValueError("Exactly four run IDs required")

    roots = []

    for index, (category, expected) in enumerate(ROOT_SPECS):
        parent = BASE / "results" / category

        if run_ids is None:
            candidates = sorted(
                report.parent
                for report in parent.glob("*/report.json")
                if is_uuid(report.parent.name)
            )
        else:
            run_id = run_ids[index]

            if not is_uuid(run_id):
                raise ValueError("Invalid run UUID: " + run_id)

            selected = parent / run_id

            candidates = (
                [selected]
                if (selected / "report.json").is_file()
                else []
            )

        if len(candidates) != 1:
            raise RuntimeError(
                f"{category}: expected one report, "
                f"found {len(candidates)}. "
                "Select explicit UUIDs using --run-ids."
            )

        folder = candidates[0].relative_to(
            BASE / "results"
        ).as_posix()

        roots.append((folder, expected))

    return roots


def parse_roots():
    import argparse

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--run-ids",
        nargs=4,
        metavar="UUID",
        help="Run IDs in K3, MEDIUM, MAIN, MULTI order"
    )

    args = parser.parse_args()

    return resolve_roots(args.run_ids)


def main(roots=None):
    if roots is None:
        roots = resolve_roots()
    mapping=json.loads((BASE/'intersections_s3_measurement.json').read_text(encoding='utf-8'))
    ids={kind:{(j,x) for j,v in mapping.items() for x in v[field]} for kind,field in [('traffic','measurement_lanes'),('signals','tls_ids')]}
    check(len(ids['traffic'])==27 and len(ids['signals'])==10,'Map counts')
    runs=set(); totals={'traffic':0,'signals':0}
    for folder, expected in roots:
        root=BASE/'results'/folder
        report=json.loads((root/'report.json').read_text(encoding='utf-8'))
        check(report['complete'] and report['passed'] and report['duration_s']==3600 and report['sample_interval_s']==5,'Report failed')
        rows=report['results']; check(len(rows)==len(expected) and {(r['scenario_id'],r['seed']) for r in rows}==set(expected),'Run coverage')
        for r in rows:
            rid=r['run_id']; check(str(uuid.UUID(rid))==rid and rid not in runs,'Run ID'); runs.add(rid)
            n=expected[r['scenario_id'],r['seed']]; check(r['demand']==r['departed']==r['arrived']==n and r['basic_checks_passed'] and r['teleport_starts']==r['collision_vehicle_step_count']==0,'Run report')
            for kind,field in [('traffic','lane_id'),('signals','tls_id')]:
                path=root/r['folder']/r[kind+'_file']; seen=set()
                with path.open(encoding='utf-8') as f:
                    for line_no,line in enumerate(f,1):
                        try:
                            x=json.loads(line); t=x['simulation_time']; key=(t,x['junction_id'],x[field])
                            check(type(t) is int and 5<=t<=3600 and t%5==0 and key[1:] in ids[kind] and key not in seen,'Sample key')
                            check(all(x[k]==r[k] for k in ('run_id','scenario_id','seed')) and x['schema_version']==1 and x['control_mode']=='fixed' and x['plan_id']=='fixed_offset45','Identity')
                            check(datetime.fromisoformat(x['event_time'].replace('Z','+00:00'))==datetime(2026,1,1,tzinfo=timezone.utc)+timedelta(seconds=t),'Event time')
                            if kind=='traffic':
                                a,b=x['vehicle_count'],x['halting_count']; check(type(a) is int and type(b) is int and 0<=b<=a,'Counts')
                                for k in ('waiting_time_s','occupancy_raw_ratio','occupancy_pct','lane_length_m','queue_extent_m'): check(type(x[k]) in (int,float) and math.isfinite(x[k]) and x[k]>=0,k)
                                check(x['occupancy_raw_ratio']<=1.000001 and abs(x['occupancy_pct']-100*x['occupancy_raw_ratio'])<=.006 and x['queue_extent_m']<=x['lane_length_m'] and x['lane_length_m']>0,'Metric bounds')
                                v=x['mean_speed_mps']; check((a==0 and v is None) or (a>0 and type(v) in (int,float) and math.isfinite(v) and v>=0),'Speed')
                            else:
                                check(x['program_id']=='0' and type(x['phase_index']) is int and x['phase_index']>=0 and isinstance(x['signal_state'],str) and bool(x['signal_state']) and math.isfinite(x['remaining_phase_s']) and x['remaining_phase_s']>=0,'Signal')
                            seen.add(key)
                        except Exception as e: raise ValueError(f'{path}:{line_no}: {e}') from e
                check(len(seen)==720*len(ids[kind])==r['record_counts'][kind],f'Coverage {path}'); totals[kind]+=len(seen)
            print(r['scenario_id'],r['seed'],'OK',flush=True)
    check(len(runs)==13 and totals=={'traffic':252720,'signals':93600},'Total counts')
    print(json.dumps(totals)); print('KALIBRASYON JSONL DOGRULAMA BASARILI')

if __name__=='__main__': main(parse_roots())
