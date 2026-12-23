"""Independent snapshot tests with fake TraCI and actual v2 catalog."""
import json
import unittest
from pathlib import Path
from types import SimpleNamespace
from datetime import datetime, timezone
from adaptif_telemetri import snapshot

BASE = Path(__file__).resolve().parent
CAT = json.loads((BASE/'sinyal_plan_katalogu_v2.json').read_text(encoding='utf-8'))
FIX = CAT['initial_plan_id']
ALT = {'K1':'k1_ana_yol_aday10','K2':'k2_yan_yol_aday10','K3':'k3_yan_yol_aday10'}
# Synthetic lane identifiers; actual TLS catalog. No network mutation.
DATA = {j:dict(tls_ids=list(v['plans'][FIX]['tls']), measurement_lanes=[f'{j}_{i}' for i in range(n)]) for (j,v),n in zip(sorted(CAT['junctions'].items()),(12,9,6))}
LENGTHS = {l:100.0 for v in DATA.values() for l in v['measurement_lanes']}

class Tests(unittest.TestCase):
    def setUp(self):
        self.active = dict.fromkeys(DATA,FIX)
        self.t = 635
        self.specs = {}
        self.sync()
        self.traci = SimpleNamespace(simulation=SimpleNamespace(getTime=lambda:self.t),
            trafficlight=SimpleNamespace(getProgram=lambda x:self.specs[x]['program_id'],getPhase=lambda x:0,
                getRedYellowGreenState=lambda x:self.specs[x]['states'][0],getNextSwitch=lambda x:self.t+10),
            lane=SimpleNamespace(getLastStepVehicleNumber=lambda x:0,getLastStepHaltingNumber=lambda x:0,
                getLastStepMeanSpeed=lambda x:-1,getWaitingTime=lambda x:0,getLastStepOccupancy=lambda x:0,
                getLastStepVehicleIDs=lambda x:[]))
    def sync(self):
        self.specs = {tls:dict(s) for j,p in self.active.items() for tls,s in CAT['junctions'][j]['plans'][p]['tls'].items()}
    def snap(self,mode='adaptive'):
        return snapshot(self.traci,DATA,LENGTHS,CAT,self.active,'test-run','S2',42,mode,self.t,datetime(2026,12,16,tzinfo=timezone.utc))
    def test_fixed(self):
        a,b=self.snap('fixed'); self.assertEqual((len(a),len(b)),(27,10)); self.assertTrue(all(r['plan_id']==FIX and r['control_mode']=='fixed' for r in a+b))
    def test_adaptive_initial(self):
        a,b=self.snap(); self.assertTrue(all(r['plan_id']==FIX and r['control_mode']=='adaptive' for r in a+b))
    def test_each_junction(self):
        for j in ALT:
            self.active=dict.fromkeys(DATA,FIX); self.active[j]=ALT[j]; self.sync(); a,b=self.snap()
            self.assertTrue(all(r['plan_id']==self.active[r['junction_id']] for r in a+b))
            self.assertTrue(any(r['junction_id']==j and r['program_id']!='0' for r in b))
            self.assertTrue(any(r['junction_id']==j and r['program_id']=='0' for r in b))
    def test_simultaneous_and_return(self):
        self.active.update(ALT); self.sync(); a,b=self.snap(); self.assertTrue(all(r['plan_id']==ALT[r['junction_id']] for r in a+b))
        self.active=dict.fromkeys(DATA,FIX); self.sync(); a,b=self.snap(); self.assertTrue(all(r['plan_id']==FIX for r in a+b))
    def test_pending_not_active(self):
        pending=ALT['K1']; a,b=self.snap(); self.assertTrue(all(r['plan_id']!=pending for r in a+b))
    def test_actual_mismatch(self):
        self.active['K1']=ALT['K1']; self.assertRaises(RuntimeError,self.snap)
    def test_fixed_rejects_alt(self):
        self.active.update(ALT); self.sync(); self.assertRaises(RuntimeError,self.snap,'fixed')
    def test_state_mismatch(self):
        self.traci.trafficlight.getRedYellowGreenState=lambda x:'bad'; self.assertRaises(RuntimeError,self.snap)
    def test_remaining_mismatch(self):
        self.traci.trafficlight.getNextSwitch=lambda x:self.t+100; self.assertRaises(RuntimeError,self.snap)
    def test_time(self):
        a,b=self.snap(); self.assertEqual({r['event_time'] for r in a+b},{'2026-01-01T00:10:35Z'}); self.assertEqual({r['produced_at_utc'] for r in a+b},{'2026-12-16T00:00:00Z'})
    def test_empty_and_json(self):
        a,b=self.snap(); self.assertTrue(all(r['mean_speed_mps'] is None and r['queue_extent_m']==0 for r in a)); json.dumps(a+b,allow_nan=False)
    def test_nonempty_metrics(self):
        self.traci.lane.getLastStepVehicleNumber=lambda x:1; self.traci.lane.getLastStepHaltingNumber=lambda x:1
        self.traci.lane.getLastStepMeanSpeed=lambda x:0.0; self.traci.lane.getWaitingTime=lambda x:12.345
        self.traci.lane.getLastStepOccupancy=lambda x:0.25; self.traci.lane.getLastStepVehicleIDs=lambda x:['v']
        self.traci.vehicle=SimpleNamespace(getSpeed=lambda x:0,getLanePosition=lambda x:80,getLength=lambda x:5)
        a,b=self.snap(); self.assertTrue(all(r['queue_extent_m']==25 and r['occupancy_pct']==25 and r['halting_count']==1 and r['waiting_time_s']==12.35 for r in a))
    def test_invalid_metrics(self):
        self.traci.lane.getLastStepOccupancy=lambda x:float('nan'); self.assertRaises(RuntimeError,self.snap)
    def test_invalid_time(self):
        self.t=636; self.assertRaises(RuntimeError,self.snap)

if __name__=='__main__': unittest.main(verbosity=2)
