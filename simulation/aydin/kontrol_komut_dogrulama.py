"""Pure command validation for control contract v2; no Kafka or TraCI."""
import json
import uuid
from datetime import datetime, timedelta
from pathlib import Path
from dataclasses import dataclass


def load_catalog():
    return json.loads(Path(__file__).with_name('sinyal_plan_katalogu_v2.json').read_text(encoding='utf-8'))


@dataclass(frozen=True)
class Verdict:
    status: str
    reason: str


def utc(value):
    if not isinstance(value, str):
        raise ValueError('timestamp type')
    dt = datetime.fromisoformat(value.replace('Z', '+00:00'))
    if dt.utcoffset() != timedelta(0):
        raise ValueError('UTC required')
    return dt


def canonical_uuid(value):
    return isinstance(value, str) and str(uuid.UUID(value)) == value


class CommandValidator:
    """One instance per run. Caller owns pending and actual active plans.

    Valid new commands consume their sequence even if expired, busy or noop.
    Invalid envelopes do not consume sequence. State is in-memory only.
    'accepted' is internal permission to queue, never proof of application.
    """
    def __init__(self, run_id, scenario_id, seed, catalog, mode='adaptive'):
        self.run_id, self.scenario_id, self.seed = run_id, scenario_id, seed
        self.catalog, self.mode = catalog, mode
        self.seen = set()
        self.last_seq = {}

    def validate(self, raw, key, now_s, active_plans, pending_junctions):
        def reject(reason):
            return Verdict('rejected', reason)
        try:
            def unique(pairs):
                result = {}
                for k, v in pairs:
                    if k in result:
                        raise ValueError('duplicate JSON field')
                    result[k] = v
                return result
            def bad_constant(value):
                raise ValueError(value)
            c = json.loads(raw, object_pairs_hook=unique, parse_constant=bad_constant)
            if not isinstance(c, dict):
                return reject('invalid_json_object')
            strings = ('command_id','run_id','scenario_id','junction_id','target_plan_id',
                       'source_produced_at_utc','decision_at_utc','reason')
            integers = ('schema_version','seed','command_seq','source_simulation_time','valid_until_simulation_time')
            if any(not isinstance(c.get(k), str) or not c[k].strip() for k in strings):
                return reject('invalid_string_field')
            if any(type(c.get(k)) is not int for k in integers):
                return reject('invalid_integer_field')
            if not canonical_uuid(c['command_id']) or not canonical_uuid(c['run_id']):
                return reject('invalid_uuid')
            source, decision = utc(c['source_produced_at_utc']), utc(c['decision_at_utc'])
        except (ValueError, TypeError, UnicodeError, OverflowError, RecursionError):
            return reject('invalid_json_or_timestamp_or_uuid')
        if c['schema_version'] != 1:
            return reject('unsupported_schema')
        if self.mode != 'adaptive':
            return reject('fixed_mode')
        if (c['run_id'], c['scenario_id'], c['seed']) != (self.run_id, self.scenario_id, self.seed):
            return reject('run_context_mismatch')
        j, pid = c['junction_id'], c['target_plan_id']
        if j not in self.catalog['junctions']:
            return reject('unknown_junction')
        if key != f'{self.run_id}|{j}'.encode('utf-8'):
            return reject('wrong_key')
        if pid not in self.catalog['junctions'][j]['plans']:
            return reject('unknown_plan')
        seq, src, expiry = c['command_seq'], c['source_simulation_time'], c['valid_until_simulation_time']
        if seq < 1 or src < 5 or src % 5 or src > now_s or expiry < src or decision < source:
            return reject('invalid_sequence_or_time')
        if c['command_id'] in self.seen:
            return reject('duplicate_command')
        if seq <= self.last_seq.get(j, 0):
            return reject('stale_sequence')
        self.seen.add(c['command_id'])
        self.last_seq[j] = seq
        if now_s > expiry:
            return Verdict('expired', 'validity_elapsed')
        if j in pending_junctions:
            return reject('junction_busy')
        if active_plans[j] == pid:
            return Verdict('noop', 'already_active')
        return Verdict('accepted', 'validated')
