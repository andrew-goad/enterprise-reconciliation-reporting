"""Re-read the pinned archive and check published near-cutoff cases with the original PostgreSQL policy.
Run: python verify_borderline_postgres.py --cds PATH --kit PATH --cases FILE --pg-bin PATH --out DIRECTORY
"""
import argparse, csv, gzip, hashlib, io, json, subprocess, sys, tempfile
from collections import Counter, defaultdict
from decimal import Decimal
from pathlib import Path
from array import array

GATES = {
    'approve_max_estimated_pd_proxy': ('pd', Decimal('.000001')),
    'approve_max_dti': ('dti', Decimal('.0001')),
    'decline_min_dti': ('dti', Decimal('.0001')),
}
D = lambda x: Decimal(str(x))

def require(value, message):
    if not value: raise ValueError(message)

def load_methods(kit):
    for x in [kit/'reproduction', kit/'reproduction/audit']:
        sys.path.insert(0,str(x))
    import check_postgres_policy_labels as native
    return native

def read_settings(cds, native):
    csvpath=next(cds.glob('Module_2*/v1.0/outputs/*_OUTPUT_strategy_run_parameter_snapshot.csv'))
    return {r['module2_run_id']:(json.loads(r['strategy_params_jsonb'],parse_float=Decimal),json.loads(r['product_policy_params_jsonb'],parse_float=Decimal))
            for r in csv.DictReader(io.StringIO(native.checked(csvpath,native.PARAM_SHA,text=True).decode('utf-8-sig')))}

def valid(config):
    risk=[config[k] for k in ('approve_max_estimated_pd_proxy','counteroffer_max_estimated_pd_proxy','review_max_estimated_pd_proxy','decline_min_estimated_pd_proxy')]
    capacity=[config[k] for k in ('approve_max_dti','review_max_dti','decline_min_dti')]
    return 0<=risk[0]<risk[1]<risk[2]<=risk[3]<=1 and 0<=capacity[0]<capacity[1]<=capacity[2]<=2

def collections(doc):
    if isinstance(doc,list): return doc
    if 'gates' in doc: return [doc]
    for value in doc.values():
        if isinstance(value,dict) and value and all(isinstance(v,dict) and 'gates' in v for v in value.values()): return list(value.values())
        if isinstance(value,list) and value and isinstance(value[0],dict) and 'gates' in value[0]: return value
    raise ValueError('Unrecognized borderline study index')

def load_selections(doc):
    slots=[]
    for g in collections(doc):
        gid=g['id']
        for gate in g['gates']:
            for loc,case in gate['neighbors'].items():
                if case: slots.append((gid,gate,loc,case))
            for case in gate['demonstrations']:
                slots.append((gid,gate,'demonstration',case))
    return slots

def records(cds,m,selected,native):
    root=cds/'site/data/full'; all_dist=defaultdict(Counter); data={}
    for shard in m['shards']:
        packed=(root/shard['file']).read_bytes()
        require(hashlib.sha256(packed).hexdigest()==shard['sha256'],'Shard digest mismatch')
        page=json.loads(gzip.decompress(packed),parse_float=Decimal)
        words=page['words']
        for j,(profiles,src_sel,outs,out_sel) in enumerate(page['rows'],page['first']):
            # Counts use every original source observation, independently of published cases.
            for src,idx in enumerate(src_sel):
                row=profiles[idx]
                for field in ('dti','pd'):
                    all_dist[src,field][D(row[m['sourceFields'].index(field)])]+=1
            if j not in selected: continue
            def unpack(header,values):
                return {k:words[v] if k in m['symbolFields'] and v is not None else v for k,v in zip(header,values,strict=True)}
            data[j] = ([unpack(m['sourceFields'],profiles[i]) for i in src_sel],
                        [unpack(m['outcomeFields'],outs[i]) for i in out_sel])
    return all_dist,data

def eval_native(cds,tmp,pg,native,rows):
    reqs, globals_, products = {}, {}, {}
    for key,row in rows.items():
        profile,run,num,field,setting,config,product_rows=row
        cid=f'{run}.{field}.{setting}'; caseid=str(key)
        reqs[key]=dict(gid=caseid,app=num,mask=0,test_key=cid,**{native.MAP[k]:v for k,v in profile.items()})
        if cid not in globals_:
            globals_[cid]=dict(test_key=cid,**config)
            products[cid]=[dict(test_key=cid,**p) for p in product_rows]
    commands=['SET jit=off;']
    for name,rs in [('audit_inputs',list(reqs.values())),('tmp_module2_strategy_params',list(globals_.values())),('tmp_module2_product_policy_params',[v for ls in products.values() for v in ls])]:
        commands.append(native.import_table(tmp,name,rs))
    commands.extend([native.native_gates(cds),*native.sql_stages(cds)])
    dest=tmp/'native-results.csv'
    commands.append(f"COPY (SELECT gid,decision_outcome,decision_path,approved_amount FROM tmp_m2_stage_6_final_decision_resolution) TO '{dest}' CSV;")
    init=subprocess.run([str(pg/'initdb'),'-D',str(tmp/'db'),'-A','trust','--no-locale'],capture_output=True,text=True,check=True)
    p=subprocess.run([str(pg/'postgres'),'--single','-D',str(tmp/'db'),'postgres'],input=' '.join(' '.join(q.splitlines()) for q in commands)+'\n',capture_output=True,text=True)
    require(p.returncode==0 and 'ERROR:' not in p.stderr and 'FATAL:' not in p.stderr and dest.exists(),str(p.stderr[-3000:]))
    with dest.open() as f: result={int(k):(outcome,route,amount) for k,outcome,route,amount in csv.reader(f)}
    require(len(result)==len(reqs),'Native SQL omitted or duplicated rows')
    return result

def main():
    ap=argparse.ArgumentParser(description=__doc__)
    for key in ('cds','kit','cases','pg-bin','out'): ap.add_argument('--'+key,required=True,type=Path)
    a=ap.parse_args(); native=load_methods(a.kit); settings=read_settings(a.cds,native)
    m=json.loads(native.checked(a.cds/'site/data/full/manifest.json',native.MANIFEST_SHA))
    artifact=json.loads(a.cases.read_text()); slots=load_selections(artifact)
    selected={int(case['id'].split('-')[-1]) for *_,case in slots}
    dist,data=records(a.cds,m,selected,native)
    tally=Counter(); sqlrows={}; seen={}; expected=[]; archive_rows={}; checked_gates=set()
    for gid,gate,loc,case in slots:
        run=gate['run']; num=int(case['id'].split('-')[-1]); runidx=m['runs'].index(run); src=m['runSource'][runidx]; field=gate['parameter']
        rawfield,tick=GATES[field]; conf,pr=settings[run]; registered=D(conf[field]); observed=D(case['observed_value'])
        source,decisions=data[num]; profile=source[src]; stored=decisions[runidx]
        require(D(gate['cutoff'])==registered and D(gate['step'])==tick,(gid,field,'setting'))
        require(D(profile[rawfield])==observed and D(case['signed_distance'])==observed-registered,(gid,field,num,'source or margin'))
        ri=m['groups'][gid]; require([decisions[v]['outcome'] for v in ri]==[case['baseline_decision'],case['challenger_decision']],(gid,num,'actual paired decisions'))
        require(case['actual_route']==stored['path'],(gid,num,'actual route'))
        ident=(gid,run,field)
        if ident not in checked_gates:
            hist=dist[src,rawfield]
            counts=(sum(n for v,n in hist.items() if v<registered),hist[registered],sum(n for v,n in hist.items() if v>registered))
            require(counts==(gate['lower_count'],gate['equal_count'],gate['upper_count']),(ident,'whole-cohort positions',counts))
            require(sum(n for v,n in hist.items() if abs(v-registered)<=D('.005'))==gate['within_neighborhood'],(ident,'neighborhood'))
            checked_gates.add(ident)
        if loc in ('below','at','above'):
            histogram=dist[src,rawfield]
            if loc=='below': extreme=max(v for v in histogram if v<registered)
            elif loc=='above': extreme=min(v for v in histogram if v>registered)
            else: extreme=registered
            require(extreme==observed,(gid,run,field,loc,num,'closer source observation exists'))
            require(histogram[extreme]==case['tied_at_distance'],(gid,run,field,loc,num,'raw tied count'))
            tally['raw_neighbor_slots']+=1
        tally['all_shown_slots']+=1
        comparison=[]
        for position,setting in [('original',registered),('below',observed-tick),('at',observed),('above',observed+tick)]:
            updated=dict(conf);updated[field]=setting
            pred=[stored['outcome'],stored['path']] if position=='original' else case['replay_'+position]
            if not valid(updated):
                require(position!='original' and pred in (None, 'INVALID_CONFIGURATION', 'INVALID_POLICY', 'UNAVAILABLE'),(gid,num,run,field,loc,position,'invalid setting presented as an outcome',pred))
                tally['invalid_policy_slots_excluded']+=1
                continue
            key=(run,num,field,setting)
            if key not in seen:
                i=len(sqlrows); seen[key]=i; sqlrows[i]=(profile,run,num,field,setting,updated,pr)
            expected.append((seen[key],position,pred,gid,num,run,field,loc))
            if position!='original': comparison.append(pred)
        if len(set(comparison))>1: tally['gate_sensitive_slots']+=1
        else: tally['gate_insensitive_slots']+=1
    a.out.mkdir(parents=True,exist_ok=True)
    with tempfile.TemporaryDirectory(prefix='border-pg-') as temp:
        res=eval_native(a.cds,Path(temp),a.pg_bin,native,sqlrows)
    outcome_classes=set(); outputs=[]
    for ndx,position,pred,gid,num,run,field,loc in expected:
        outcome,path,amount=res[ndx]
        if position=='original':
            require([outcome,path]==pred,(gid,num,run,field,loc,position,pred,outcome,path));outcome_classes.add(outcome)
        else: require(outcome==pred,(gid,num,run,field,loc,position,pred,outcome,path))
        outputs.append(dict(group=gid,side_run=run,gate=field,slot=loc,application_id=f'APP-{num:08d}',position=position,setting=str(sqlrows[ndx][4]),sql_outcome=outcome,sql_path=path,sql_amount=amount))
    with (a.out/'native_cases.csv').open('w',newline='') as f:
        w=csv.DictWriter(f,fieldnames=list(outputs[0]));w.writeheader();w.writerows(outputs)
    receipt={'candidate_sha256':hashlib.sha256(a.cases.read_bytes()).hexdigest(),'archive_manifest_sha256':native.MANIFEST_SHA,'original_module2_sql_sha256':native.SQL_HASH,'postgresql':subprocess.check_output([str(a.pg_bin/'postgres'),'--version'],text=True).strip(),'all_archived_shards_checked':len(m['shards']),'paired_strategies':len(collections(artifact)),'distinct_displayed_applications':len(selected),'unique_native_what_if_or_observed_scenarios':len(sqlrows),'matched_expected_SQL_results':len(outputs),'decision_classes':sorted(outcome_classes),'counts':dict(tally),'all_passed':True}
    text=json.dumps(receipt,indent=2)+'\n';(a.out/'native_borderline_validation.json').write_text(text); print(text)
if __name__=='__main__':main()
