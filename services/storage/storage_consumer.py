import argparse
import hashlib
import json
import math
import os
import re
import time
from datetime import datetime, timedelta
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from uuid import UUID

TEXT = set('metric_id run_id scenario_id control_mode junction_id plan_id'.split())
INT = set('schema_version seed window_id window_start_s window_end_s first_simulation_time last_simulation_time max_vehicle_count max_halting_count approach_max_vehicle_count approach_max_halting_count snapshot_count unique_snapshot_count complete_snapshot_count aligned_snapshot_count expected_snapshot_count distinct_plan_count'.split())
NUMBER = set('avg_vehicle_count avg_halting_count avg_speed_mps avg_occupancy_pct max_occupancy_pct avg_waiting_time_s avg_total_waiting_time_s avg_queue_extent_m max_queue_extent_m approach_avg_vehicle_count approach_avg_halting_count approach_avg_occupancy_pct approach_max_occupancy_pct approach_avg_queue_m approach_max_queue_m'.split())
BOOL = {'plan_changed', 'window_complete'}
STAMP = {'event_time', 'source_produced_at_utc', 'metrics_generated_at_utc'}
NULLABLE = {'source_produced_at_utc', 'avg_speed_mps', 'avg_waiting_time_s'}
FIELDS = TEXT | INT | NUMBER | BOOL | STAMP
IDENTITY = ['schema_version', 'run_id', 'scenario_id', 'seed', 'control_mode', 'junction_id', 'window_id']


def validate(row, key):
    if not isinstance(row, dict) or set(row) != FIELDS:
        raise ValueError('Unexpected metric fields')
    for name, value in row.items():
        if value is None and name in NULLABLE:
            continue
        if name in TEXT:
            ok = isinstance(value, str) and bool(value)
        elif name in INT:
            ok = type(value) is int and (name == 'seed' or value >= 0)
        elif name in NUMBER:
            ok = type(value) in (int, float) and math.isfinite(value) and value >= 0
        elif name in BOOL:
            ok = type(value) is bool
        else:
            ok = isinstance(value, str) and datetime.fromisoformat(value).utcoffset() == timedelta(0)
        if not ok:
            raise ValueError('Invalid field: ' + name)
    if row['schema_version'] != 2 or not row['window_complete']:
        raise ValueError('Unsupported or incomplete metric')
    if row['control_mode'] not in ('fixed', 'adaptive'):
        raise ValueError('Invalid control mode')
    identity = json.dumps({k: row[k] for k in IDENTITY}, separators=(',', ':'), ensure_ascii=False)
    if hashlib.sha256(identity.encode()).hexdigest() != row['metric_id']:
        raise ValueError('metric_id mismatch')
    if key != f"{row['run_id']}|{row['junction_id']}".encode():
        raise ValueError('Kafka key mismatch')


SIGNAL_FIELDS = set(('schema_version run_id scenario_id seed control_mode junction_id plan_id '
                     'simulation_time event_time produced_at_utc tls_id program_id phase_index '
                     'signal_state remaining_phase_s').split())
EVENT_FIELDS = set(('schema_version event_id command_id run_id scenario_id seed junction_id command_seq '
                    'status previous_plan_id target_plan_id active_plan_id source_simulation_time '
                    'received_simulation_time applied_simulation_time source_produced_at_utc decision_at_utc '
                    'received_at_utc applied_at_utc event_at_utc safe_switch_wait_sim_s end_to_end_latency_ms '
                    'changed_tls_ids reason').split())
DENSITY_FIELDS = set((
    'metric_id run_id scenario_id seed junction_id window_id '
    'window_end_s plan_id source_produced_at_utc '
    'metrics_generated_at_utc valid junction_density_level '
    'approach_density_level junction_result approach_result '
    'both_high both_low'
).split())

DENSITY_RESULT_FIELDS = set((
    'junction_id valid density_level indicator_levels '
    'high_indicator_count medium_or_high_indicator_count '
    'calibration_status reason'
).split())

DESTINATIONS = {
    'density': ('STORAGE_DENSITY_TOPIC', 'traffic.density',
                'STORAGE_DENSITY_TABLE', 'traffic_density'),
    'metrics': ('STORAGE_METRICS_TOPIC', 'traffic.metrics', 'STORAGE_METRICS_TABLE', 'traffic_metrics'),
    'signals': ('STORAGE_SIGNALS_TOPIC', 'signals.raw', 'STORAGE_SIGNALS_TABLE', 'signal_states'),
    'events': ('STORAGE_EVENTS_TOPIC', 'control.events', 'STORAGE_EVENTS_TABLE', 'control_events'),
}


def require(ok, message):
    if not ok:
        raise ValueError(message)


def utc_stamp(value):
    require(isinstance(value, str), 'Timestamp must be a string')
    dt = datetime.fromisoformat(value)
    require(dt.utcoffset() == timedelta(0), 'UTC timestamp required')
    return dt


def uint(value, bits=32):
    return type(value) is int and 0 <= value < 2**bits


def text(value):
    return isinstance(value, str) and bool(value.strip())


def number(value):
    return type(value) in (int, float) and math.isfinite(value) and value >= 0


def common(row, key):
    require(type(row['schema_version']) is int and row['schema_version'] == 1, 'Unsupported schema version')
    require(text(row['run_id']) and row['scenario_id'] in ('S1', 'S2', 'S3') and row['junction_id'] in ('K1', 'K2', 'K3'), 'Invalid identity')
    require(type(row['seed']) is int and -2**31 <= row['seed'] < 2**31, 'Invalid seed')
    require(key == f"{row['run_id']}|{row['junction_id']}".encode(), 'Kafka key mismatch')


def validate_signal(row, key):
    require(isinstance(row, dict) and set(row) == SIGNAL_FIELDS, 'Unexpected signal fields')
    common(row, key)
    require(row['control_mode'] in ('fixed', 'adaptive'), 'Invalid control mode')
    for f in ('plan_id', 'tls_id', 'program_id', 'signal_state'):
        require(text(row[f]), 'Invalid signal field: ' + f)
    for f in ('simulation_time', 'phase_index'):
        require(uint(row[f]), 'Invalid signal field: ' + f)
    require(number(row['remaining_phase_s']), 'Invalid remaining phase')
    utc_stamp(row['event_time'])
    if row['produced_at_utc'] is not None:
        utc_stamp(row['produced_at_utc'])


def validate_event(row, key):
    require(isinstance(row, dict) and set(row) == EVENT_FIELDS, 'Unexpected control event fields')
    common(row, key)
    for f in ('event_id', 'command_id', 'run_id'):
        require(text(row[f]), 'Invalid UUID field: ' + f)
        UUID(row[f])
    require(uint(row['command_seq'], 64) and row['command_seq'] > 0, 'Invalid command sequence')
    for f in ('target_plan_id', 'reason'):
        require(text(row[f]), 'Invalid event field: ' + f)
    for f in ('previous_plan_id', 'active_plan_id'):
        require(row[f] is None or text(row[f]), 'Invalid event field: ' + f)
    for f in ('source_simulation_time', 'received_simulation_time'):
        require(uint(row[f]), 'Invalid event field: ' + f)
    source, decision, received, event = (utc_stamp(row[f]) for f in ('source_produced_at_utc', 'decision_at_utc', 'received_at_utc', 'event_at_utc'))
    require(source <= decision <= received <= event, 'Invalid UTC ordering')
    ids = row['changed_tls_ids']
    require(isinstance(ids, list) and all(text(x) for x in ids) and len(set(ids)) == len(ids), 'Invalid changed TLS IDs')
    status = row['status']
    require(status in ('applied', 'accepted', 'noop', 'rejected', 'expired', 'failed'), 'Unknown event status')
    if status == 'applied':
        require(uint(row['applied_simulation_time']) and uint(row['safe_switch_wait_sim_s']), 'Missing applied time')
        require(row['source_simulation_time'] <= row['received_simulation_time'] <= row['applied_simulation_time'], 'Invalid simulation ordering')
        require(row['safe_switch_wait_sim_s'] == row['applied_simulation_time'] - row['received_simulation_time'], 'Invalid safe switch wait')
        require(utc_stamp(row['applied_at_utc']) == event, 'Invalid applied UTC time')
        require(number(row['end_to_end_latency_ms']) and math.isclose(row['end_to_end_latency_ms'], (event-source).total_seconds()*1000, abs_tol=0.001), 'Invalid end-to-end latency')
        require(bool(ids) and row['active_plan_id'] == row['target_plan_id'] and row['active_plan_id'] != row['previous_plan_id'], 'Inconsistent applied plan')
    else:
        require(all(row[f] is None for f in ('applied_simulation_time', 'applied_at_utc', 'safe_switch_wait_sim_s', 'end_to_end_latency_ms')), 'Non-applied event has application fields')
        if status == 'failed':
            require(not ids or row['active_plan_id'] is None, 'Partial failure cannot claim active plan')
        else:
            require(not ids and row['active_plan_id'] == row['previous_plan_id'], 'Non-applied event changed plan')
        if status == 'noop':
            require(row['active_plan_id'] == row['target_plan_id'], 'Invalid noop')



def validate_density(row, key):
    require(
        isinstance(row, dict) and set(row) == DENSITY_FIELDS,
        'Unexpected density fields'
    )

    require(text(row['run_id']), 'Invalid run ID')
    UUID(row['run_id'])

    require(row['scenario_id'] in ('S1', 'S2', 'S3'),
            'Invalid scenario')
    require(row['junction_id'] in ('K1', 'K2', 'K3'),
            'Invalid junction')

    require(type(row['seed']) is int and
            -2**31 <= row['seed'] < 2**31, 'Invalid seed')

    require(key == f"{row['run_id']}|{row['junction_id']}".encode(),
            'Kafka key mismatch')

    require(text(row['metric_id']), 'Invalid metric ID')
    require(text(row['plan_id']), 'Invalid plan ID')

    for field in ('window_id', 'window_end_s'):
        require(uint(row[field]) and row[field] > 0,
                'Invalid window field: ' + field)

    utc_stamp(row['metrics_generated_at_utc'])

    if row['source_produced_at_utc'] is not None:
        utc_stamp(row['source_produced_at_utc'])

    levels = (None, 'low', 'medium', 'high')

    for field in ('junction_density_level',
                  'approach_density_level'):
        require(row[field] in levels,
                'Invalid density level: ' + field)

    for field in ('valid', 'both_high', 'both_low'):
        require(type(row[field]) is bool,
                'Invalid boolean: ' + field)

    for field in ('junction_result', 'approach_result'):
        result = row[field]

        require(isinstance(result, dict) and
                set(result) == DENSITY_RESULT_FIELDS,
                'Invalid density result: ' + field)

        require(result['junction_id'] == row['junction_id'],
                'Nested junction mismatch')

        require(type(result['valid']) is bool,
                'Invalid nested validity')

        require(result['density_level'] in levels,
                'Invalid nested density level')

        indicators = result['indicator_levels']

        require(isinstance(indicators, dict) and
                all(text(k) and text(v)
                    for k, v in indicators.items()),
                'Invalid indicator levels')

        for name in ('high_indicator_count',
                     'medium_or_high_indicator_count'):
            require(uint(result[name]),
                    'Invalid indicator count')

        require(result['calibration_status'] is None or
                text(result['calibration_status']),
                'Invalid calibration status')

        require(isinstance(result['reason'], str),
                'Invalid density reason')

    high = (
        row['valid']
        and row['junction_density_level'] == 'high'
        and row['approach_density_level'] == 'high'
    )

    low = (
        row['valid']
        and row['junction_density_level'] == 'low'
        and row['approach_density_level'] == 'low'
    )

    require(row['both_high'] == high, 'BOTH_HIGH mismatch')
    require(row['both_low'] == low, 'BOTH_LOW mismatch')


def prepare(row, kind):
    # Historical signal snapshots and older v2 metrics lack the real UTC timestamp.
    if isinstance(row, dict) and kind == 'signals' and set(row) == SIGNAL_FIELDS - {'produced_at_utc'}:
        row['produced_at_utc'] = None
    if isinstance(row, dict) and kind == 'metrics' and row.get('schema_version') == 2 and set(row) == FIELDS - {'source_produced_at_utc'}:
        row['source_produced_at_utc'] = None
    return row


def validate_record(row, key, kind):
    {'metrics': validate, 'signals': validate_signal, 'events': validate_event, 'density': validate_density}[kind](row, key)


def insert_records(rows, kind):
    from urllib.error import HTTPError, URLError
    from http.client import HTTPException

    if not rows:
        return

    _, _, table_env, default_table = DESTINATIONS[kind]
    table = os.getenv(table_env, default_table)

    if table not in (default_table, default_table + '_kafka_test'):
        raise ValueError('Invalid destination table')

    params = urlencode({
        'query': f'INSERT INTO traffic.{table} FORMAT JSONEachRow',
        'date_time_input_format': 'best_effort',
        'async_insert': 0,
        'wait_end_of_query': 1,
        'input_format_skip_unknown_fields': 0,
        'input_format_json_named_tuples_as_objects': 1
    })

    payload = ''.join(
        json.dumps(row, allow_nan=False) + '\n'
        for row in rows
    ).encode('utf-8')

    req = Request(
        os.getenv('CLICKHOUSE_URL',
                  'http://127.0.0.1:8123').rstrip('/') + '/?' + params,
        data=payload,
        headers={
            'X-ClickHouse-User': os.getenv(
                'CLICKHOUSE_USER', 'traffic_user'),
            'X-ClickHouse-Key': os.getenv(
                'CLICKHOUSE_PASSWORD', 'traffic_local_dev'),
            'Content-Type': 'application/json'
        },
        method='POST'
    )

    for attempt in range(5):
        try:
            with urlopen(req, timeout=15) as response:
                body = response.read()

                if body.strip():
                    raise RuntimeError(
                        'Unexpected ClickHouse response: '
                        + body.decode(errors='replace')
                    )

            return

        except HTTPError as exc:
            try:
                detail = exc.read().decode(errors='replace')
            except OSError:
                detail = str(exc)
            finally:
                exc.close()

            print(
                f'INSERT HTTP ERROR {exc.code}: {detail[:1000]}',
                flush=True
            )

            if exc.code not in (408, 429, 500, 502, 503, 504):
                raise

            if attempt == 4:
                raise

        except (URLError, TimeoutError, ConnectionError,
                HTTPException) as exc:

            print(
                f'INSERT CONNECTION ERROR: {exc}',
                flush=True
            )

            if attempt == 4:
                raise

        delay = 2 ** attempt

        print(
            f'INSERT RETRY {attempt + 1}/4 | delay={delay}s',
            flush=True
        )

        time.sleep(delay)


def insert_record(row, kind):
    insert_records([row], kind)


def insert_metric(row):
    insert_record(row, 'metrics')

def consume(limit, idle_timeout, kind="metrics"):
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer({
        'bootstrap.servers': os.getenv(
            'KAFKA_BOOTSTRAP_SERVERS', '127.0.0.1:9092'),
        'group.id': os.getenv(
            'STORAGE_GROUP_ID', f'traffic-storage-{kind}-v1'),
        'auto.offset.reset': os.getenv(
            'STORAGE_AUTO_OFFSET_RESET', 'earliest'),
        'enable.auto.commit': False,
        'enable.auto.offset.store': False,
        'allow.auto.create.topics': False
    })

    stored = 0
    rows = []
    offsets = {}
    pending_since = None
    closing = False

    def flush():
        nonlocal stored, pending_since

        if not offsets:
            return

        if rows:
            insert_records(rows, kind)

        required = [
            TopicPartition(topic, partition, offset)
            for (topic, partition), offset in offsets.items()
        ]

        result = consumer.commit(
            offsets=required,
            asynchronous=False
        )

        if not result or any(p.error is not None for p in result):
            raise RuntimeError('Kafka offset commit failed')

        observed = {
            (p.topic, p.partition): p.offset
            for p in result
        }

        if observed != offsets:
            raise RuntimeError('Kafka committed offset mismatch')

        for row in rows:
            stored += 1

            record_id = (
                row.get("metric_id")
                or row.get("event_id")
                or f"{row['tls_id']}:{row['simulation_time']}"
            )

            print(f'STORED {stored} {record_id}', flush=True)

        rows.clear()
        offsets.clear()
        pending_since = None

    def on_revoke(c, partitions):
        if not closing:
            flush()

    def on_lost(c, partitions):
        if not closing:
            raise RuntimeError('Kafka partition ownership lost')

    try:
        topic_env, default_topic, _, _ = DESTINATIONS[kind]

        consumer.subscribe(
            [os.getenv(topic_env, default_topic)],
            on_revoke=on_revoke,
            on_lost=on_lost
        )

        last = time.monotonic()

        while not limit or stored < limit:
            msg = consumer.poll(0.2)

            if msg is not None:
                if msg.error():
                    raise RuntimeError(str(msg.error()))

                last = time.monotonic()
                row = json.loads(msg.value())

                legacy = (
                    kind == 'metrics'
                    and isinstance(row, dict)
                    and (
                        'schema_version' not in row
                        or (
                            type(row['schema_version']) is int
                            and row['schema_version'] == 1
                        )
                    )
                )

                if legacy:
                    print(
                        f'SKIP LEGACY partition={msg.partition()} '
                        f'offset={msg.offset()}',
                        flush=True
                    )
                else:
                    prepare(row, kind)
                    validate_record(row, msg.key(), kind)
                    rows.append(row)

                if pending_since is None:
                    pending_since = time.monotonic()

                key = (msg.topic(), msg.partition())
                offsets[key] = msg.offset() + 1

            if offsets and (
                len(rows) >= 100
                or time.monotonic() - pending_since >= 2
                or (limit and stored + len(rows) >= limit)
            ):
                flush()

            if msg is None and idle_timeout:
                if time.monotonic() - last >= idle_timeout:
                    flush()

                    if limit and stored >= limit:
                        break

                    raise TimeoutError(
                        'No Kafka messages within timeout'
                    )

        flush()

    finally:
        closing = True
        consumer.close()

    print(f'SUCCESS stored={stored}', flush=True)


def main():
    p = argparse.ArgumentParser()
    p.add_argument('--kind', choices=DESTINATIONS, default='metrics')
    p.add_argument('--limit', type=int, default=0)
    p.add_argument('--idle-timeout', type=int, default=0)
    p.add_argument('--validate-file', type=Path)
    args = p.parse_args()
    if args.limit < 0 or args.idle_timeout < 0:
        p.error('Negative limit or timeout')
    if args.validate_file:
        count = 0
        for line in args.validate_file.read_text(encoding='utf-8-sig').splitlines():
            row = json.loads(line)
            prepare(row, args.kind)
            validate_record(row, f"{row['run_id']}|{row['junction_id']}".encode(), args.kind)
            count += 1
        fields = {'metrics': FIELDS, 'signals': SIGNAL_FIELDS, 'events': EVENT_FIELDS, 'density': DENSITY_FIELDS}[args.kind]
        print(f'VALID records={count} fields={len(fields)}')
    else:
        consume(args.limit, args.idle_timeout, args.kind)


if __name__ == '__main__':
    main()
