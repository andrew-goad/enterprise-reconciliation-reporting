"""Query a named matched application directly from its hash-pinned CDS shard."""
import argparse
import gzip
import itertools
import json
import sys
from pathlib import Path

import numpy as np

from audit.replay_policy_routes import BANDS, PRODUCTS, FAMILIES, ROUTES, available_settings, compute, expand, same
from audit.recover_gate_fields import rebuild_gate_fields
from audit.check_cg06_rule import MANIFEST, checked_source, digest, require, PIN

def inspect(cds,gid,app):
    ns=int(app.removeprefix('APP-'))
    require(1<=ns<=50000 and app==f'APP-{ns:08d}','Invalid application')
    m=json.loads(checked_source(cds,MANIFEST))
    i,j=m['groups'][gid]; src=m['runSource'][i]; require(src==m['runSource'][j],'Unmatched source')
    desc=m['shards'][(ns-1)//100]
    data=(cds/'site/data/full'/desc['file']).read_bytes()
    require(digest(data)==desc['sha256'],'Invalid shard')
    shard=json.loads(gzip.decompress(data))
    rows=shard['rows'][ns-shard['first']]
    raw=rows[0][rows[1][src]]
    original={k:shard['words'][v] if k in m['symbolFields'] else v for k,v in zip(m['sourceFields'],raw,strict=True)}
    d={k:np.array([PRODUCTS.index(v) if k=='product' else BANDS.index(v) if k=='band' else float(v)]) for k,v in original.items()}
    gate=rebuild_gate_fields(ns,original['band'],m['sources'][src])
    d.update(major=np.array([gate['major_derogatory_flag']]),bankrupt=np.array([gate['bankruptcy_flag']]),
             delinquencies=np.array([gate['delinquency_count_12m']]),util=np.array([float(gate['utilization_rate'])]))
    settings=available_settings(cds)
    x,y=[expand(settings[m['runs'][n]],d['product']) for n in [i,j]]
    changed=[k for k,fields in FAMILIES.items() if any(not same(x[f],y[f]) for f in fields)]
    swaps=[]
    for k in range(len(changed)+1):
        for selected in itertools.combinations(changed,k):
            a=x.copy()
            for fam in selected:
                for f in FAMILIES[fam]:a[f]=y[f]
            rt,amt=compute(d,a)
            swaps.append({'challenger_families':list(selected),'final_path':ROUTES[rt[0]],'approved_cents':None if amt[0]==-1 else int(amt[0])})
    for check,n in zip((swaps[0],swaps[-1]),(i,j)):
        saved=rows[2][rows[3][n]]
        require(check['final_path']==shard['words'][saved[8]] and check['approved_cents']==(None if saved[1] is None else round(saved[1]*100)),'Endpoint mismatch')
    return {'source_revision':PIN,'group':gid,'application':app,'source':m['sources'][src],'original':original,'original_gate_inputs':gate,'substitutions':swaps}

if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('cds',type=Path);parser.add_argument('group');parser.add_argument('application')
    args=parser.parse_args()
    print(json.dumps(inspect(args.cds,args.group,args.application),indent=2,default=str))
