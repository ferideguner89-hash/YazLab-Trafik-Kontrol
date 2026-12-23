import unittest
import json
from uuid import uuid4
from kontrol_olay_uretimi import build_event, event_key

class EventTests(unittest.TestCase):
    def setUp(self):
        self.c = dict(command_id=str(uuid4()),run_id=str(uuid4()),scenario_id='S2',seed=42,junction_id='K1',command_seq=1,target_plan_id='k1_ana_yol_aday10',source_simulation_time=625,source_produced_at_utc='2026-12-10T12:00:00.000Z',decision_at_utc='2026-12-10T12:00:00.300Z',valid_until_simulation_time=745)
        self.o = dict(command_id=self.c['command_id'],junction_id='K1',target_plan_id=self.c['target_plan_id'],previous_plan_id='fixed_offset45',active_plan_id=self.c['target_plan_id'],received_simulation_time=626,event_simulation_time=631,applied_simulation_time=631,changed_tls_ids=['1522241730','2235026743','8228661646'],status='applied',reason='safe_cycle_boundary')
    def build(self):
        return build_event(self.c,self.o,'2026-12-10T12:00:00.400Z','2026-12-10T12:00:05.400Z')
    def nonapplied(self,status):
        self.o.update(status=status,changed_tls_ids=[],active_plan_id=self.o['previous_plan_id'])
        if status=='noop': self.o['previous_plan_id']=self.o['active_plan_id']=self.c['target_plan_id']
        e=self.build()
        for k in ('applied_simulation_time','applied_at_utc','safe_switch_wait_sim_s','end_to_end_latency_ms'): self.assertIsNone(e[k])
        self.assertEqual(e['changed_tls_ids'],[])
    def test_applied(self):
        e=self.build(); self.assertEqual(e['safe_switch_wait_sim_s'],5); self.assertAlmostEqual(e['end_to_end_latency_ms'],5400); self.assertEqual(e['applied_simulation_time'],631)
    def test_noop(self): self.nonapplied('noop')
    def test_rejected(self): self.nonapplied('rejected')
    def test_expired(self): self.nonapplied('expired')
    def test_failed(self): self.nonapplied('failed')
    def test_accepted(self): self.nonapplied('accepted')
    def test_partial_failure(self):
        self.o.update(status='failed',active_plan_id=None,changed_tls_ids=['1522241730']); e=self.build(); self.assertIsNone(e['active_plan_id']); self.assertIsNone(e['end_to_end_latency_ms']); self.assertEqual(e['changed_tls_ids'],['1522241730'])
    def test_partial_false_success(self):
        self.o.update(status='failed'); self.assertRaises(ValueError,self.build)
    def test_clock_order(self):
        self.c['decision_at_utc']='2026-12-10T12:00:06Z'; self.assertRaises(ValueError,self.build)
    def test_naive_time(self):
        self.c['decision_at_utc']='2026-12-10T12:00:00'; self.assertRaises(ValueError,self.build)
    def test_expired_application(self):
        self.c['valid_until_simulation_time']=630; self.assertRaises(ValueError,self.build)
    def test_correlation(self):
        self.o['command_id']=str(uuid4()); self.assertRaises(ValueError,self.build)
    def test_unique_event_id(self): self.assertNotEqual(self.build()['event_id'],self.build()['event_id'])
    def test_key_json(self):
        e=self.build(); self.assertEqual(event_key(e),self.c['run_id']+'|K1'); self.assertEqual(json.loads(json.dumps(e,allow_nan=False)),e)
    def test_no_changes(self):
        self.o['changed_tls_ids']=[]; self.assertRaises(ValueError,self.build)
    def test_simulation_order(self):
        self.o['event_simulation_time']=625; self.assertRaises(ValueError,self.build)

if __name__=='__main__': unittest.main(verbosity=2)
