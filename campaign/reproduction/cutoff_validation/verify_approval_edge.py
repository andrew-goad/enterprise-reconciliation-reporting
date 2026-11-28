"""Show how the inclusive review band affects the CG02 baseline approval example."""
import argparse,gzip,hashlib,json,sys,tempfile
from decimal import Decimal
from pathlib import Path
from verify_borderline_postgres import read_settings,load_methods,eval_native,valid
def main():
    p=argparse.ArgumentParser(description=__doc__)
    for k in ('cds','kit','pg-bin','out'):p.add_argument('--'+k,type=Path,required=True)
    a=p.parse_args(); n=load_methods(a.kit); m=json.loads(n.checked(a.cds/'site/data/full/manifest.json',n.MANIFEST_SHA))
    num=29058; idx=m['groups']['CG02'][0]; run=m['runs'][idx]
    assert run=='M2-01'
    spec=next(row for row in m['shards'] if row['first']<=num<=row['last']);packed=(a.cds/'site/data/full'/spec['file']).read_bytes()
    assert hashlib.sha256(packed).hexdigest()==spec['sha256']
    sh=json.loads(gzip.decompress(packed),parse_float=Decimal);arr,src,outs,sel=sh['rows'][num-sh['first']];w=sh['words']
    raw=arr[src[m['runSource'][idx]]]; prof={k:w[v] if k in m['symbolFields'] else v for k,v in zip(m['sourceFields'],raw,strict=True)}
    truth=w[outs[sel[idx]][0]]
    conf,product=read_settings(a.cds,n)[run];field='approve_max_estimated_pd_proxy'; configured=conf[field]; tick=Decimal('.000001');buf=conf['borderline_threshold_buffer_pct']
    eligible=[]
    cutoff=configured*(1-buf)
    for ss in m['shards']:
        b=(a.cds/'site/data/full'/ss['file']).read_bytes()
        assert hashlib.sha256(b).hexdigest()==ss['sha256']
        tile=json.loads(gzip.decompress(b), parse_float=Decimal)
        for aid,(profs,selections,obs,choice) in enumerate(tile['rows'],start=tile['first']):
            f=profs[selections[m['runSource'][idx]]]; risk=f[m['sourceFields'].index('pd')]
            if tile['words'][obs[choice[idx]][0]]=='APPROVE' and risk<cutoff: eligible.append((cutoff-risk,aid))
    eligible.sort()
    assert eligible[0][1]==num
    closest_ties=sum(1 for gap,_ in eligible if gap==eligible[0][0])
    values=[configured-i*tick for i in range(7)];rows={}
    for i,v in enumerate(values):
        conf1=dict(conf);conf1[field]=v;assert valid(conf1)
        rows[i]=(prof,run,num,field,v,conf1,product)
    with tempfile.TemporaryDirectory(prefix='approve-edge-') as directory: out=eval_native(a.cds,Path(directory),a.pg_bin,n,rows)
    assert truth=='APPROVE' and all(out[i][0]=='APPROVE' for i in range(6)) and out[6][0]=='MANUAL_REVIEW',out
    report={'comparison':'CG02','side':'baseline','run':run,'application':'APP-00029058','observed_pd':str(prof['pd']),'registered_cap':str(configured),'relative_review_buffer':str(buf),'configured_near_side_of_buffer':str(configured*(1-buf)),'observed_pd_below_buffer_in_percentage_points':str((configured*(1-buf)-prof['pd'])*100),'approved_below_edge':len(eligible),'nearest_eligible_ties':closest_ties,'postgresql_checked':[{'approval_cap':str(v),'lower_edge_of_review_band':str(v*(1-buf)),'outcome':out[i][0],'path':out[i][1]} for i,v in enumerate(values)],'scope':'All other policy settings and source fields fixed. Under the original policy this application was an approval. The adjacent two legal policy settings demonstrate an actual approval-to-review transition.'}
    a.out.write_text(json.dumps(report,indent=2)+'\n');print(json.dumps(report,indent=2))
if __name__=='__main__':main()
