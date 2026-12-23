import json
import unittest
import uuid
from kontrol_komut_dogrulama import CommandValidator, load_catalog


class ValidationTests(unittest.TestCase):
    def setUp(self):
        self.run = str(uuid.uuid4())
        self.catalog = load_catalog()
        self.v = CommandValidator(self.run, 'S2', 42, self.catalog)
        self.active = {j: 'fixed_offset45' for j in self.catalog['junctions']}
        self.c = dict(schema_version=1, command_id=str(uuid.uuid4()), run_id=self.run,
                      scenario_id='S2', seed=42, junction_id='K1', target_plan_id='k1_ana_yol_aday10',
                      command_seq=1, source_simulation_time=625, valid_until_simulation_time=745,
                      source_produced_at_utc='2026-12-16T19:00:00Z',
                      decision_at_utc='2026-12-16T19:00:01Z', reason='test')

    def check(self, status, reason, now=626, pending=(), key=None, raw=None):
        result = self.v.validate(json.dumps(self.c) if raw is None else raw,
                                 f'{self.run}|{self.c["junction_id"]}'.encode() if key is None else key,
                                 now, self.active, pending)
        self.assertEqual((result.status, result.reason), (status, reason))

    def test_valid(self): self.check('accepted', 'validated')
    def test_invalid_json(self): self.check('rejected', 'invalid_json_or_timestamp_or_uuid', raw='{')
    def test_array(self): self.check('rejected', 'invalid_json_object', raw='[]')
    def test_missing(self):
        del self.c['reason']; self.check('rejected', 'invalid_string_field')
    def test_bool(self):
        self.c['seed'] = True; self.check('rejected', 'invalid_integer_field')
    def test_schema(self):
        self.c['schema_version'] = 2; self.check('rejected', 'unsupported_schema')
    def test_run(self):
        self.c['run_id'] = str(uuid.uuid4()); self.check('rejected', 'run_context_mismatch')
    def test_seed(self):
        self.c['seed'] = 43; self.check('rejected', 'run_context_mismatch')
    def test_scenario(self):
        self.c['scenario_id'] = 'S1'; self.check('rejected', 'run_context_mismatch')
    def test_junction(self):
        self.c['junction_id'] = 'K4'; self.check('rejected', 'unknown_junction')
    def test_plan(self):
        self.c['target_plan_id'] = 'k2_yan_yol_aday10'; self.check('rejected', 'unknown_plan')
    def test_key(self): self.check('rejected', 'wrong_key', key=b'wrong')
    def test_duplicate(self):
        self.check('accepted', 'validated'); self.check('rejected', 'duplicate_command')
    def test_stale(self):
        self.c['command_seq'] = 2; self.check('accepted', 'validated')
        self.c.update(command_id=str(uuid.uuid4()), command_seq=1); self.check('rejected', 'stale_sequence')
    def test_expired(self): self.check('expired', 'validity_elapsed', now=746)
    def test_expiry_boundary(self): self.check('accepted', 'validated', now=745)
    def test_noop(self):
        self.c['target_plan_id'] = 'fixed_offset45'; self.check('noop', 'already_active')
    def test_busy(self): self.check('rejected', 'junction_busy', pending={'K1'})
    def test_fixed(self):
        self.v.mode = 'fixed'; self.check('rejected', 'fixed_mode')
    def test_future(self): self.check('rejected', 'invalid_sequence_or_time', now=624)
    def test_timestamp(self):
        self.c['decision_at_utc'] = '2026-12-16T19:00:01'; self.check('rejected', 'invalid_json_or_timestamp_or_uuid')
    def test_uuid(self):
        self.c['command_id'] = 'bad'; self.check('rejected', 'invalid_json_or_timestamp_or_uuid')
    def test_other_junctions(self):
        self.check('accepted', 'validated')
        for j in ('K2', 'K3'):
            self.c.update(junction_id=j, target_plan_id=j.lower()+'_yan_yol_aday10', command_id=str(uuid.uuid4()))
            self.check('accepted', 'validated', pending={'K1'})
    def test_return(self):
        self.active['K1'] = self.c['target_plan_id']; self.c['target_plan_id'] = 'fixed_offset45'
        self.check('accepted', 'validated')
    def test_busy_consumes_sequence(self):
        self.check('rejected', 'junction_busy', pending={'K1'})
        self.c['command_id'] = str(uuid.uuid4()); self.check('rejected', 'stale_sequence')
    def test_invalid_does_not_consume(self):
        self.check('rejected', 'wrong_key', key=b'bad'); self.check('accepted', 'validated')


if __name__ == '__main__':
    unittest.main(verbosity=2)
