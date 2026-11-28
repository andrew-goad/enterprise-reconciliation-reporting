"""Check the four observed and one-setting policy configurations for CG02 APP-00036598.
Run from this directory with Python 3.12 and a local PostgreSQL 16.2 installation:
  python verify_cg02_risk_limit_swap.py --cds CDS_CHECKOUT --kit CAMPAIGN_KIT --pg-bin PG_BIN --out fresh_cg02_risk_limit_swap.json
"""
import argparse
import gzip
import hashlib
import json
import subprocess
import tempfile
from decimal import Decimal
from pathlib import Path
from verify_borderline_postgres import eval_native, load_methods, read_settings, require, valid

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    for name in ('cds','kit','pg-bin','out'):
        parser.add_argument('--'+name,type=Path,required=True)
    args=parser.parse_args(); native=load_methods(args.kit)
    manifest=json.loads(native.checked(args.cds/'site/data/full/manifest.json',native.MANIFEST_SHA))
    i,j=manifest['groups']['CG02']; require(manifest['runSource'][i]==manifest['runSource'][j],'Matched population')
    num=36598; parameter='approve_max_estimated_pd_proxy'
    shard=next(s for s in manifest['shards'] if s['first']<=num<=s['last'])
    packed=(args.cds/'site/data/full'/shard['file']).read_bytes()
    require(hashlib.sha256(packed).hexdigest()==shard['sha256'],'Source shard identity')
    tile=json.loads(gzip.decompress(packed),parse_float=Decimal); words=tile['words']
    profiles,sp,outcomes,op=tile['rows'][num-tile['first']]
    values=profiles[sp[manifest['runSource'][i]]]
    profile={k:words[v] if k in manifest['symbolFields'] else v for k,v in zip(manifest['sourceFields'],values,strict=True)}
    settings=read_settings(args.cds,native); rows={}; labels=[]; recorded=[]
    for current,other in [(i,j),(j,i)]:
        run=manifest['runs'][current]; alt=manifest['runs'][other]
        raw=outcomes[op[current]]
        archived={k:(words[v] if k in manifest['symbolFields'] and v is not None else v) for k,v in zip(manifest['outcomeFields'],raw,strict=True)}
        recorded.append([archived['outcome'],archived['path'],archived['approved']])
        start,products=settings[run]
        for label,limit in [('registered',start[parameter]),('swap_only_approval_risk_limit',settings[alt][0][parameter])]:
            scenario=dict(start);scenario[parameter]=limit
            require(valid(scenario),'Invalid policy settings')
            rows[len(rows)]=(profile,run,num,parameter,limit,scenario,products);labels.append(label)
    with tempfile.TemporaryDirectory(prefix='cg02-limit-') as dirname:
        results=eval_native(args.cds,Path(dirname),args.pg_bin,native,rows)
    for k,actual in [(0,recorded[0]),(2,recorded[1])]:
        outcome,route,amount=results[k];require([outcome,route,Decimal(amount) if amount else None]==actual,'Recorded endpoint differs')
    require(results[0][:2]==('COUNTEROFFER','COUNTEROFFER_FEASIBLE') and Decimal(results[0][2])==Decimal('18500.00'),'Baseline decision and offer')
    require(results[1][:2]==results[2][:2]==('APPROVE','APPROVE_AS_REQUESTED') and Decimal(results[1][2])==Decimal(results[2][2])==profile['request']==Decimal('18509.50'),'Sufficiency of single baseline risk-limit change')
    require(results[3][:2]==results[0][:2] and Decimal(results[3][2])==Decimal(results[0][2]),'Reverse growth-policy substitution')
    output={'comparison':'CG02','application_id':'APP-00036598','input_commit':'ebd2b8e57f26d5ecc879690c1f513e347ce013dc','source_shard':shard['file'],'source_shard_sha256':shard['sha256'],'original_module2_sql_sha256':native.SQL_HASH,'archived_parameters_sha256':native.PARAM_SHA,'postgresql':subprocess.check_output([str(args.pg_bin/'postgres'),'--version'],text=True).strip(),'estimated_pd':str(profile['pd']),'requested_amount':str(profile['request']),'parameter':parameter,'checks':[],'all_passed':True}
    for k,row in rows.items():
        outcome,route,amount=results[k]
        output['checks'].append({'source_policy':row[1],'test':labels[k],'approval_risk_limit':str(row[4]),'decision':outcome,'route':route,'offer_amount':amount or None})
    text=json.dumps(output,indent=2)+'\n'; args.out.write_text(text);print(text)
if __name__=='__main__': main()
