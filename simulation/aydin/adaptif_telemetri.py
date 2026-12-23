"""Shared fixed/adaptive snapshot builder; no Kafka or SUMO startup side effects."""
import math
from datetime import datetime, timedelta, timezone
from ortak_olcum_test import EPOCH, INTERVAL, SCENARIOS, queue_extent, require


def snapshot(traci, data, lengths, catalog, active, run_id, scenario, seed, mode, t, produced_at=None):
    require(mode in ('fixed', 'adaptive') and scenario in SCENARIOS, 'Invalid mode/scenario')
    require(type(t) is int and 0 < t <= 3600 and t % INTERVAL == 0, 'Invalid snapshot time')
    require(traci.simulation.getTime() == t, 'Simulation time mismatch')
    require(set(data) == set(active) == set(catalog['junctions']), 'Junction mismatch')
    active = dict(active)
    stamp = produced_at if produced_at is not None else datetime.now(timezone.utc)
    require(stamp.utcoffset() is not None, 'Timezone required')
    common = dict(schema_version=1, run_id=run_id, scenario_id=scenario, seed=seed,
                  control_mode=mode, simulation_time=t,
                  event_time=(EPOCH + timedelta(seconds=t)).isoformat().replace('+00:00','Z'),
                  produced_at_utc=stamp.astimezone(timezone.utc).isoformat().replace('+00:00','Z'))
    traffic, signals = [], []
    for j, info in data.items():
        plan = active[j]
        require(plan in catalog['junctions'][j]['plans'], 'Unknown plan '+j)
        require(mode != 'fixed' or plan == catalog['initial_plan_id'], 'Fixed plan mismatch')
        specs = catalog['junctions'][j]['plans'][plan]['tls']
        require(set(specs) == set(info['tls_ids']), 'TLS mismatch '+j)
        base = dict(common, junction_id=j, plan_id=plan)
        for tls in info['tls_ids']:
            spec = specs[tls]
            pid = traci.trafficlight.getProgram(tls)
            phase = traci.trafficlight.getPhase(tls)
            state = traci.trafficlight.getRedYellowGreenState(tls)
            remaining = traci.trafficlight.getNextSwitch(tls) - t
            require(pid == spec['program_id'] and 0 <= phase < len(spec['states']) and state == spec['states'][phase], 'Actual signal mismatch '+tls)
            require(math.isfinite(remaining) and 0 <= remaining <= spec['durations_s'][phase]+1e-6, 'Invalid remaining time '+tls)
            signals.append(dict(base, tls_id=tls, program_id=pid, phase_index=phase,
                                signal_state=state, remaining_phase_s=round(remaining,2)))
        for lane in info['measurement_lanes']:
            n = traci.lane.getLastStepVehicleNumber(lane)
            h = traci.lane.getLastStepHaltingNumber(lane)
            speed = traci.lane.getLastStepMeanSpeed(lane) if n else None
            wait = traci.lane.getWaitingTime(lane)
            occ = traci.lane.getLastStepOccupancy(lane)
            length = lengths[lane]
            require(0 <= h <= n and math.isfinite(wait) and wait >= 0 and
                    (speed is None or math.isfinite(speed) and speed >= 0) and
                    0 <= occ <= 1.000001 and math.isfinite(length) and length > 0, 'Invalid lane metrics '+lane)
            q = queue_extent(traci, lane, length)
            traffic.append(dict(base, lane_id=lane, vehicle_count=n, halting_count=h,
                mean_speed_mps=round(speed,2) if speed is not None else None,
                waiting_time_s=round(wait,2), occupancy_raw_ratio=round(occ,6),
                occupancy_pct=round(occ*100,2), lane_length_m=round(length,2), queue_extent_m=q))
    return traffic, signals
