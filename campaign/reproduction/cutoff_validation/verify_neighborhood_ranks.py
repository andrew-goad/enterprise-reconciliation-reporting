"""Verify each whole-neighborhood sensitivity count and tie break using the original SQL.
Uses one temporary, disposable PostgreSQL database per run. See verify_borderline_postgres.py.
"""
import argparse, csv, gzip, hashlib, json, subprocess, tempfile
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from pathlib import Path
from verify_borderline_postgres import load_methods,read_settings,valid,require,eval_native,collections,GATES,D
def main():
    p=argparse.ArgumentParser(description=__doc__)
    for k in ('cds','kit','cases','pg-bin','out'):p.add_argument('--'+k,type=Path,required=True)
    p.add_argument('--workers',type=int,default=2)
    a=p.parse_args(); native=load_methods(a.kit); m=json.loads(native.checked(a.cds/'site/data/full/manifest.json',native.MANIFEST_SHA))
    settings=read_settings(a.cds,native); registry=defaultdict(dict)
    for pair in collections(json.loads(a.cases.read_text())):
        for gate in pair['gates']: registry[gate['run']][gate['parameter']]=gate
    eligible=defaultdict(list)
    watch=defaultdict(list)
    for r,gg in registry.items():
        ri=m['runs'].index(r)
        for k,g in gg.items():
            f,step=GATES[k];watch[m['runSource'][ri]].append((r,ri,k,m['sourceFields'].index(f),D(g['cutoff'])))
    near=D('.005'); coh=0
    for shard in m['shards']:
        packed=(a.cds/'site/data/full'/shard['file']).read_bytes()
        require(hashlib.sha256(packed).hexdigest()==shard['sha256'],'Source identity')
        sh=json.loads(gzip.decompress(packed),parse_float=Decimal); words=sh['words']
        for num,(ps,sidx,os,oidx) in enumerate(sh['rows'],start=sh['first']):
            coh+=1
            for src,terms in watch.items():
                prof=None;raw=ps[sidx[src]]
                for r,ri,gate,idx,cut in terms:
                    gap=raw[idx]-cut
                    if abs(gap)>near: continue
                    if prof is None:prof={k:words[v] if k in m['symbolFields'] else v for k,v in zip(m['sourceFields'],raw,strict=True)}
                    eligible[r].append((num,gate,gap,prof,words[os[oidx[ri]][0]]))
    require(coh==50000,'Source cohort size')
    for r in eligible:
        require(len(eligible[r])==sum(g['within_neighborhood'] for g in registry[r].values()),r+' observed neighborhood count')
    def per_run(r):
        conf,products=settings[r]; dbrows={}; idx=0; probes=defaultdict(dict); param_cache={}
        for num,gate,gap,profile,original in eligible[r]:
            rawfield,tick=GATES[gate]
            for delta in [-1,0,1]:
                v=profile[rawfield]+delta*tick
                key=(gate,v)
                if key not in param_cache:
                    c=dict(conf);c[gate]=v;param_cache[key]=c if valid(c) else None
                c=param_cache[key]
                if c is None:continue
                dbrows[idx]=(profile,r,num,gate,v,c,products);probes[num,gate][delta]=idx;idx+=1
        with tempfile.TemporaryDirectory(prefix='border-rank-') as dd: output=eval_native(a.cds,Path(dd),a.pg_bin,native,dbrows)
        observed=defaultdict(Counter); ranked=defaultdict(list); counts=Counter()
        for num,gate,gap,profile,original in eligible[r]:
            values=probes[num,gate]; nom=conf[gate]
            for delta,idx in values.items():
                if dbrows[idx][4]==nom:require(output[idx][0]==original,(r,gate,num,'exact registered replay mismatch'))
            if len(values)<3: kind='incomplete_triplets_within_neighborhood'
            else:
                if len({output[i][0] for i in values.values()})>1:
                    kind='sensitive_within_neighborhood';ranked[gate,original].append((abs(gap),num))
                else:kind='stable_within_neighborhood'
            observed[gate][kind]+=1
            counts[kind]+=1
        for gate,detail in registry[r].items():
            for kind in ('incomplete_triplets_within_neighborhood','sensitive_within_neighborhood','stable_within_neighborhood'):
                require(observed[gate][kind]==detail[kind],(r,gate,kind,observed[gate][kind],detail[kind]))
            demos={d['selected_decision']:d for d in detail['demonstrations']}
            require(set(demos)=={label for (f,label),values in ranked.items() if f==gate and values},(gate,r,'missing display case'))
            for label,demo in demos.items():
                values=sorted(ranked[gate,label]);dist,num=values[0]
                require(num==int(demo['id'].split('-')[-1]) and len(values)==demo['eligible_count'] and sum(1 for d,_ in values if d==dist)==demo['tied_at_distance'],(r,gate,label,values[:5],demo))
        result={'run':r,'native_legal_perturbations':len(dbrows),'eligible_account_gate_observations':len(eligible[r]),'classification_counts':dict(counts),'published_demonstrations_covered':sum(len(g['demonstrations']) for g in registry[r].values())}
        print(r,len(dbrows),'verified',flush=True);return result
    with ThreadPoolExecutor(max_workers=a.workers) as pool: reports=list(pool.map(per_run,sorted(registry)))
    totals=Counter();counts=Counter()
    for r in reports:
        totals.update({k:r[k] for k in ('native_legal_perturbations','eligible_account_gate_observations','published_demonstrations_covered')});counts.update(r['classification_counts'])
    result={'cases_sha256':hashlib.sha256(a.cases.read_bytes()).hexdigest(),'original_module2_sql_sha256':native.SQL_HASH,'postgresql':subprocess.check_output([str(a.pg_bin/'postgres'),'--version'],text=True).strip(),'source_shards':len(m['shards']),'unique_runs':len(reports),'unique_run_gates':sum(len(gg) for gg in registry.values()),'totals':dict(totals),'classification_counts':dict(counts),'results':reports,'pass':True}
    a.out.write_text(json.dumps(result,indent=2)+'\n')
if __name__=='__main__':main()
