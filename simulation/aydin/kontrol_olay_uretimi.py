"""Build v2 control.events payloads; no Kafka or TraCI dependency."""
from datetime import datetime, timezone
from uuid import UUID, uuid4


def utc_now():
    return datetime.now(timezone.utc).isoformat().replace('+00:00', 'Z')


def parse_utc(value):
    dt = datetime.fromisoformat(value.replace('Z', '+00:00'))
    if dt.utcoffset() is None or dt.utcoffset().total_seconds() != 0:
        raise ValueError('UTC timestamp required')
    return dt


def build_event(command, outcome, received_at_utc, event_at_utc):
    """Use original command and actual captured timestamps, never synthetic time.

    Only structurally correlatable commands may be passed here. Failed partial
    applications must supply observed changed TLS IDs and active_plan_id=None.
    """
    for field in ('command_id', 'run_id'):
        UUID(command[field])
    for field in ('command_id', 'junction_id', 'target_plan_id'):
        if outcome[field] != command[field]:
            raise ValueError('Outcome mismatch: ' + field)
    status = outcome['status']
    if status not in ('applied', 'noop', 'rejected', 'expired', 'failed', 'accepted'):
        raise ValueError('Unknown status')
    source, decision, received, event = map(parse_utc, (command['source_produced_at_utc'], command['decision_at_utc'], received_at_utc, event_at_utc))
    if not source <= decision <= received <= event:
        raise ValueError('Clock ordering invalid')
    r = outcome['received_simulation_time']; t = outcome['event_simulation_time']
    if type(r) is not int or type(t) is not int or not 0 <= r <= t:
        raise ValueError('Invalid simulation times')
    changed = list(outcome['changed_tls_ids'])
    if any(not isinstance(x, str) or not x for x in changed) or len(set(changed)) != len(changed):
        raise ValueError('Invalid TLS IDs')
    active = outcome['active_plan_id']; previous = outcome['previous_plan_id']
    applied = status == 'applied'
    if applied:
        if not changed or active != command['target_plan_id'] or active == previous or outcome['applied_simulation_time'] != t or t > command['valid_until_simulation_time'] or command['source_simulation_time'] > r:
            raise ValueError('Inconsistent application')
    elif status == 'failed':
        if changed and active is not None:
            raise ValueError('Partial failure cannot claim active plan')
    elif changed or active != previous:
        raise ValueError('Non-applied event changed plan')
    if status == 'noop' and active != command['target_plan_id']:
        raise ValueError('Invalid noop')
    if not isinstance(outcome['reason'], str) or not outcome['reason'].strip():
        raise ValueError('Reason required')
    result = {k: command[k] for k in ('command_id','run_id','scenario_id','seed','junction_id','command_seq','target_plan_id','source_simulation_time','source_produced_at_utc','decision_at_utc')}
    result.update(schema_version=1, event_id=str(uuid4()), status=status,
                  previous_plan_id=previous, active_plan_id=active,
                  received_simulation_time=r, applied_simulation_time=t if applied else None,
                  received_at_utc=received_at_utc, applied_at_utc=event_at_utc if applied else None,
                  event_at_utc=event_at_utc, safe_switch_wait_sim_s=t-r if applied else None,
                  end_to_end_latency_ms=(event-source).total_seconds()*1000 if applied else None,
                  changed_tls_ids=changed, reason=outcome['reason'])
    return result


def event_key(event):
    return event['run_id'] + '|' + event['junction_id']
