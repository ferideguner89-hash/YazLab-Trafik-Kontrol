"""Deterministic fault injection into the real safe controller, without SUMO/Kafka."""
import unittest
from types import SimpleNamespace
from uuid import uuid4
from guvenli_plan_uygulama import SafePlanController
from kontrol_komut_dogrulama import load_catalog
from kontrol_olay_uretimi import build_event

class FakeTLS:
    def __init__(self, specs):
        self.specs=specs; self.program={k:'0' for k in specs}; self.fail=None
    def getProgram(self,k): return self.program[k]
    def getPhase(self,k): return 0
    def getRedYellowGreenState(self,k): return self.specs[k]['states'][0]
    def getNextSwitch(self,k): return 100
    def setProgram(self,k,p):
        if k==self.fail: raise RuntimeError('injected failure')
        self.program[k]=p
    def setPhaseDuration(self,k,d): pass

class Tests(unittest.TestCase):
    def setup_controller(self):
        cat=load_catalog(); ctrl=SafePlanController.__new__(SafePlanController)
        ctrl.catalog=cat; ctrl.active={j:cat['initial_plan_id'] for j in cat['junctions']}
        specs={k:s for j,p in ctrl.active.items() for k,s in ctrl.spec(j,p).items()}
        ctrl.tl=FakeTLS(specs); ctrl.pending={}; ctrl.time=60; ctrl.failed=False; ctrl.transitions=0
        ctrl.previous={k:3 for k in specs}; ctrl.starts={k:55 for k in specs}
        # At t=61 old phase 0 has 39 seconds remaining; emulate new duration.
        ctrl.tl.next={k:100 for k in specs}
        ctrl.tl.getNextSwitch=lambda k:ctrl.tl.next[k]
        ctrl.tl.setPhaseDuration=lambda k,d:ctrl.tl.next.__setitem__(k,61+d)
        return ctrl
    def command(self,ctrl,j):
        target=next(p for p in ctrl.catalog['junctions'][j]['plans'] if p!=ctrl.active[j])
        return dict(command_id=str(uuid4()),run_id=str(uuid4()),scenario_id='S2',seed=42,junction_id=j,target_plan_id=target,command_seq=1,source_simulation_time=60,source_produced_at_utc='2026-12-16T12:00:00Z',decision_at_utc='2026-12-16T12:00:01Z',valid_until_simulation_time=180)
    def test_partial_failure(self):
        ctrl=self.setup_controller(); c=self.command(ctrl,'K1'); ctrl.enqueue(c,61)
        old=ctrl.spec('K1',ctrl.active['K1']); new=ctrl.spec('K1',c['target_plan_id'])
        changed=sorted(k for k in old if old[k]['program_id']!=new[k]['program_id']); ctrl.tl.fail=changed[1]
        with self.assertRaisesRegex(RuntimeError,'injected failure'): ctrl.step(61)
        self.assertTrue(ctrl.failed); self.assertEqual(ctrl.completed_events,[]); self.assertIn('K1',ctrl.pending)
        observed=sorted(k for k in old if ctrl.tl.getProgram(k)!=old[k]['program_id']); self.assertEqual(observed,changed[:1])
        outcome=dict(command_id=c['command_id'],junction_id='K1',target_plan_id=c['target_plan_id'],previous_plan_id=ctrl.active['K1'],active_plan_id=None,received_simulation_time=61,event_simulation_time=61,changed_tls_ids=observed,status='failed',reason='controller_fail_stop')
        e=build_event(c,outcome,'2026-12-16T12:00:02Z','2026-12-16T12:00:03Z'); self.assertEqual(e['status'],'failed'); self.assertIsNone(e['active_plan_id']); self.assertIsNone(e['end_to_end_latency_ms'])
        with self.assertRaisesRegex(RuntimeError,'Controller failed'): ctrl.step(62)
    def test_completed_preserved(self):
        ctrl=self.setup_controller(); c=self.command(ctrl,'K2'); d=self.command(ctrl,'K1'); ctrl.enqueue(c,61); ctrl.enqueue(d,61)
        old=ctrl.spec('K1',ctrl.active['K1']); new=ctrl.spec('K1',d['target_plan_id']); ctrl.tl.fail=sorted(k for k in old if old[k]['program_id']!=new[k]['program_id'])[0]
        with self.assertRaisesRegex(RuntimeError,'injected failure'): ctrl.step(61)
        self.assertEqual(len(ctrl.completed_events),1); self.assertEqual(ctrl.completed_events[0]['junction_id'],'K2'); self.assertEqual(ctrl.completed_events[0]['status'],'applied'); self.assertNotIn('K2',ctrl.pending); self.assertTrue(ctrl.failed)

if __name__=='__main__': unittest.main(verbosity=2)
