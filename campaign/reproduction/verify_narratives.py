"""Tie the data used in every portfolio narrative to the independent replay
and verify each featured application's original exported outcomes.
Usage: python verify_narratives.py PACKAGE_DIRECTORY CDS_CHECKOUT [--output receipt.json]
"""
import argparse
import gzip
import hashlib
import json
from decimal import Decimal
from pathlib import Path


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('package',type=Path)
    parser.add_argument('cds_repo',type=Path)
    parser.add_argument('--output',type=Path)
    args=parser.parse_args()
    summaries=json.loads((args.package/'campaign.json').read_bytes())
    narratives=json.loads((args.package/'narratives.json').read_bytes())
    data=args.cds_repo/'site/data/full'
    manifest=json.loads((data/'manifest.json').read_bytes())
    assert set(narratives)=={r['id'] for r in summaries['groups']}==set(manifest['groups'])
    keys={'matched':'matched','decision_changed':'decisions_changed','gained':'gained',
          'lost':'lost','net':'net','baseline_offers':'baseline_offers','challenger_offers':'challenger_offers'}
    groups=[]
    for g in summaries['groups']:
        name=g['id']
        s=narratives[name]
        for gkey,nkey in keys.items():
            assert g[gkey]==s['numbers'][nkey],(name,gkey)
        assert Decimal(g['delta_amount'])==Decimal(s['numbers']['amount_delta']),name
        assert abs(Decimal(g['delta_expected_loss'])-Decimal(s['numbers']['modeled_loss_delta']))<Decimal('.01'),name
        t=s['primary_transition']
        assert g['transitions'][t['from']][t['to']]==t['count'],name
        top=max((count,a,b) for a,targets in g['transitions'].items() for b,count in targets.items() if a!=b)
        assert top==(t['count'],t['from'],t['to']),name
        assert sum(r['eligible'] for r in s['products'])==g['matched']
        assert sum(r['decisions_changed'] for r in s['products'])==g['decision_changed']
        assert s['product']==max(s['products'],key=lambda r:(r['change_rate'],r['decisions_changed'],r['name']))
        sample=s['example']; app=int(sample['id'].removeprefix('APP-'))
        spec=next(q for q in manifest['shards'] if q['first']<=app<=q['last'])
        encoded=(data/spec['file']).read_bytes()
        assert hashlib.sha256(encoded).hexdigest()==spec['sha256']
        shard=json.loads(gzip.decompress(encoded)); words=shard['words']
        sources,srefs,decisions,drefs=shard['rows'][app-shard['first']]
        a,b=manifest['groups'][name]
        srcidx=manifest['runSource'][a]
        assert manifest['runSource'][b]==srcidx
        profile=dict(zip(manifest['sourceFields'],sources[srefs[srcidx]]))
        sides=[dict(zip(manifest['outcomeFields'],decisions[drefs[i]])) for i in (a,b)]
        assert [words[d['outcome']] for d in sides]==[sample['baseline'],sample['challenger']]
        assert sample['request']==profile['request'] and sample['product']==words[profile['product']]
        assert sample['principal']==[q['approved'] for q in sides]
        assert sample['reason']==[words[q['primary']] if q['primary'] is not None else None for q in sides]
        groups.append({'group':name,'case':sample['id'],'portfolio_totals':'matched','featured_case':'matched original shard'})
    result={'narratives_verified':len(groups),'groups':groups,'source_sha256':{
        'narratives.json':hashlib.sha256((args.package/'narratives.json').read_bytes()).hexdigest(),
        'campaign.json':hashlib.sha256((args.package/'campaign.json').read_bytes()).hexdigest()}}
    text=json.dumps(result,indent=2)+'\n'
    if args.output: args.output.write_text(text)
    else: print(text,end='')

if __name__=='__main__':
    main()
