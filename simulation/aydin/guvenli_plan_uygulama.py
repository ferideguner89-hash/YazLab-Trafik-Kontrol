"""Catalog-driven safe switching; call once per one-second SUMO step."""
import xml.etree.ElementTree as ET
from pathlib import Path


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def prepare_programs(base, output, catalog):
    base = Path(base)
    root = ET.parse(base / 'aydin_k2_offset45.add.xml').getroot()
    require(len(root)==1 and root[0].attrib=={'id':'8228661656','programID':'0','offset':'45'} and not len(root[0]), 'Offset definition mismatch')
    net = {p.get('id'):p for p in ET.parse(base/'aydin.net.xml').getroot().findall('tlLogic') if p.get('programID')=='0'}
    added=set()
    for info in catalog['junctions'].values():
        fixed=info['plans'][catalog['initial_plan_id']]['tls']
        for plan in info['plans'].values():
            require(set(plan['tls'])==set(fixed),'TLS set mismatch')
            for tls,spec in plan['tls'].items():
                original=net[tls]; phases=original.findall('phase'); d=spec['durations_s']; pid=spec['program_id']
                require(original.get('type')=='static' and len(d)==4 and sum(d)==90 and d[1]==d[3]==6 and min(d)>0,'Unsafe duration')
                require(spec['states']==[p.get('state') for p in phases] and spec['states']==fixed[tls]['states'],'State mismatch')
                require(spec['offset_s']==fixed[tls]['offset_s'],'Offset mismatch')
                if pid=='0':
                    require(d==[float(p.get('duration')) for p in phases],'Baseline mismatch'); continue
                require(spec['offset_s']==0,'Alternative offset unsupported')
                require((tls,pid) not in added,'Duplicate alternative program'); added.add((tls,pid))
                logic=ET.SubElement(root,'tlLogic',{'id':tls,'programID':pid,'offset':'0','type':'static'})
                for p,duration in zip(phases,d): ET.SubElement(logic,'phase',{**p.attrib,'duration':str(duration)})
    ET.indent(root); ET.ElementTree(root).write(output,encoding='utf-8',xml_declaration=True)
    return output


class SafePlanController:
    def __init__(self, traci, catalog):
        self.tl=traci.trafficlight; self.catalog=catalog; self.pending={}; self.time=0; self.transitions=0; self.failed=False
        require(traci.simulation.getTime()==0,'Initialize at time zero')
        self.active={j:catalog['initial_plan_id'] for j in catalog['junctions']}
        self.previous={}; self.starts={}
        for j,info in catalog['junctions'].items():
            fixed=self.spec(j,self.active[j]); alternatives=set()
            for plan in info['plans'].values():
                for tls,s in plan['tls'].items():
                    logics={x.programID:x for x in self.tl.getAllProgramLogics(tls)}
                    require(s['program_id'] in logics,'Missing program '+tls)
                    phases=logics[s['program_id']].phases
                    require([p.duration for p in phases]==s['durations_s'] and [p.state for p in phases]==s['states'],'Loaded program mismatch '+tls)
                    if s['program_id']!='0': alternatives.add(tls)
            for tls,s in fixed.items():
                if tls in alternatives:
                    require(s['initial_phase']==0,'Unsupported initial phase')
                    self.tl.setProgram(tls,'0'); self.tl.setPhase(tls,0); self.tl.setPhaseDuration(tls,s['durations_s'][0])
                p=s['initial_phase']; self.previous[tls]=p; self.starts[tls]=None
                require(self.tl.getProgram(tls)=='0' and self.tl.getPhase(tls)==p and self.tl.getRedYellowGreenState(tls)==s['states'][p] and self.tl.getNextSwitch(tls)==39,'Initial state mismatch '+tls)

    def spec(self,j,p): return self.catalog['junctions'][j]['plans'][p]['tls']

    def enqueue(self, command, received_s):
        """Only call after CommandValidator returns accepted, before step processing."""
        j=command['junction_id']; target=command['target_plan_id']
        require(not self.failed and j not in self.pending and target!=self.active[j] and received_s==self.time+1,'Invalid queue operation')
        self.spec(j,target)
        self.pending[j]=(dict(command),received_s)

    def step(self,t):
        require(not self.failed,'Controller failed; stop simulation')
        self.completed_events=[]
        try: return self._step(t)
        except Exception:
            self.failed=True
            raise

    def _step(self,t):
        require(t==self.time+1,'One-second steps required'); self.time=t; wrapped=set(); events=self.completed_events
        for j,pid in self.active.items():
            for tls,s in self.spec(j,pid).items():
                p=self.tl.getPhase(tls); old=self.previous[tls]
                require(0<=p<4 and self.tl.getProgram(tls)==s['program_id'] and self.tl.getRedYellowGreenState(tls)==s['states'][p],'Unexpected state '+tls)
                if p!=old:
                    require(p==(old+1)%4,'Phase skipped '+tls)
                    if self.starts[tls] is not None: require(t-self.starts[tls]==s['durations_s'][old],'Phase duration mismatch '+tls)
                    self.transitions+=1; self.previous[tls]=p; self.starts[tls]=t
                    if old==3 and p==0: wrapped.add(tls)
        for j,(c,received) in list(self.pending.items()):
            target=c['target_plan_id']; old=self.spec(j,self.active[j]); new=self.spec(j,target)
            event={'command_id':c['command_id'],'junction_id':j,'previous_plan_id':self.active[j],'target_plan_id':target,'received_simulation_time':received,'event_simulation_time':t,'changed_tls_ids':[]}
            if t>c['valid_until_simulation_time']:
                event.update(status='expired',reason='validity_elapsed',active_plan_id=self.active[j]); events.append(event); del self.pending[j]; continue
            changed={tls for tls in old if old[tls]['program_id']!=new[tls]['program_id']}
            require(changed,'No program changes')
            if not changed<=wrapped: continue
            remaining={}
            for tls in sorted(changed):
                spent=old[tls]['durations_s'][0]-(self.tl.getNextSwitch(tls)-t)
                require(0<=spent<=1 and old[tls]['states']==new[tls]['states'],'Unsafe boundary '+tls)
                remaining[tls]=new[tls]['durations_s'][0]-spent
            for tls in sorted(changed):
                before=self.tl.getRedYellowGreenState(tls)
                self.tl.setProgram(tls,new[tls]['program_id'])
                require(self.tl.getPhase(tls)==0 and self.tl.getRedYellowGreenState(tls)==before,'Switch state mismatch '+tls)
                self.tl.setPhaseDuration(tls,remaining[tls])
                require(self.tl.getProgram(tls)==new[tls]['program_id'] and abs(self.tl.getNextSwitch(tls)-t-remaining[tls])<1e-6,'Switch duration mismatch '+tls)
                event['changed_tls_ids'].append(tls)
            self.active[j]=target; del self.pending[j]
            event.update(status='applied',reason='safe_cycle_boundary',active_plan_id=target,applied_simulation_time=t,safe_switch_wait_sim_s=t-received); events.append(event)
        return events
