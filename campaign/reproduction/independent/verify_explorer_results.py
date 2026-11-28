"""Cross-check the generated campaign totals and each group narrative against independent replay.

python verify_explorer_results.py --cds PATH_TO_CDS --receipt receipt.json --site PATH_TO_SITE --output checks.json
"""
import argparse
from collections import Counter
from decimal import Decimal
import gzip
import hashlib
import json
from pathlib import Path

FIELDS = ['outcome','approved','approvedEL','payment','pti','primary','secondary','tertiary','path','resolution']
PUBLIC = ['decision_outcome','approved_amount','approved_expected_loss_amount','approved_monthly_payment_proxy',
          'approved_payment_to_income_ratio','primary_reason_code','secondary_reason_code','tertiary_reason_code',
          'decision_path','decision_resolution_source']
SYMBOLS = {'outcome','primary','secondary','tertiary','path','resolution','product','band'}
CATEGORIES = ('APPROVE','COUNTEROFFER','MANUAL_REVIEW','DECLINE')


def read(p):
    return json.loads(p.read_bytes(),parse_float=Decimal)


def audit(site, receipt_file, cds):
    facts=read(receipt_file); summary=read(site/'campaign.json'); story=read(site/'narratives.json')
    root=cds/'site/data/full';manifest=read(root/'manifest.json')
    outputs={r['id']:r for r in summary['groups']}
    checks=Counter(); sampled_cases={}
    def equal(test,a,b,context):
        if a!=b:
            raise ValueError(f'{test} {context}: result={a!r}, expected={b!r}')
        checks[test]+=1
    equal('group coverage',len(outputs),20,'')
    equal('group coverage',set(outputs),set(facts['groups']),'')
    equal('group coverage',set(outputs),set(story),'')
    equal('outcome scope',summary['contract']['outcome_fields'],PUBLIC,'')
    equal('source coverage',summary['archived_application_run_observations'],facts['archived_rows'],'')
    for source,target in [('matched','applications'),('decision_changed','decision_changed'),('any_output_changed','any_changed'),
                          ('offer_changed','gross'),('net','net'),('gained','gained'),('lost','lost')]:
        equal('campaign counts',summary['totals'][source],facts['campaign_pair_observations'][target],source)
    for group,t in facts['groups'].items():
        v=outputs[group]; s=story[group]
        for source,target in [('matched','applications'),('decision_changed','decision_changed'),('any_output_changed','any_changed'),
                              ('offer_changed','gross'),('net','net'),('gained','gained'),('lost','lost'),
                              ('baseline_offers','baseline_offers'),('challenger_offers','challenger_offers')]:
            equal('portfolio counts',v[source],t[target],group+' '+source)
        for source,target in [('delta_amount','approved_amount_delta'),('delta_expected_loss','approved_expected_loss_delta')]:
            if abs(Decimal(v[source])-Decimal(t[target]))>=Decimal('.0051'):
                raise ValueError(group+' '+source)
            checks['portfolio monetary deltas']+=1
        for orig,full in zip(FIELDS,PUBLIC):
            equal('field counts',v['field_counts'][full],t['field_mismatches'][orig],group+' '+full)
        for left in CATEGORIES:
            for right in CATEGORIES:
                equal('transition cells incl zeros',v['transitions'][left][right],t['transition_matrix'].get(f'{left} -> {right}',0),group)
        nums=s['numbers']
        for source,target in [('matched','applications'),('decisions_changed','decision_changed'),('net','net'),('gained','gained'),('lost','lost'),
                              ('baseline_offers','baseline_offers'),('challenger_offers','challenger_offers')]:
            equal('narrative counts',nums[source],t[target],group+' '+source)
        for src,target in [('amount_delta','approved_amount_delta'),('modeled_loss_delta','approved_expected_loss_delta')]:
            if abs(Decimal(nums[src])-Decimal(t[target]))>Decimal('.005'):
                raise ValueError(group+' '+src)
            checks['narrative monetary deltas']+=1
        products=[k.split(':')[1] for k in t['segments'] if k.startswith('product:')]
        equal('narrative product coverage',{z['name'] for z in s['products']},set(products),group)
        for item in s['products']:
            seg=t['segments']['product:'+item['name']]
            for k,key in [('eligible','population'),('decisions_changed','decision_changed'),('gained','gained'),('lost','lost')]:
                equal('narrative product counts',item[k],seg[key],group+' '+item['name'])
            if abs(Decimal(item['change_rate']) - Decimal(seg['decision_changed'])/seg['population'])>Decimal('.00000000000001'):
                raise ValueError(group+' product rate')
            checks['narrative product rates']+=1
        selected=s['product']['name']
        def change_rate(product):
            item=t['segments']['product:'+product]
            return Decimal(item['decision_changed'])/item['population']
        equal('highest product decision-change rate',change_rate(selected),max(change_rate(name) for name in products),group)
        p=s['primary_transition'];key=p['from']+' -> '+p['to']
        equal('headline-transition count',p['count'],t['transition_matrix'][key],group)
        off_diagonal=[n for pair,n in t['transition_matrix'].items() if len(set(pair.split(' -> ')))==2]
        equal('headline-transition rank',p['count'],max(off_diagonal),group)
        example=s['example']; app=example['id']; n=int(app.removeprefix('APP-'))
        shard=next(ch for ch in manifest['shards'] if ch['first']<=n<=ch['last'])
        bin_contents=(root/shard['file']).read_bytes()
        equal('example source digest',hashlib.sha256(bin_contents).hexdigest(),shard['sha256'],group)
        chunk=json.loads(gzip.decompress(bin_contents),parse_float=Decimal)
        srcset,src_pointer,values,pointers=chunk['rows'][n-chunk['first']]
        li,ri=manifest['groups'][group]
        left,right=values[pointers[li]],values[pointers[ri]]
        word=chunk['words']
        equal('narrative account outcome',[example['baseline'],example['challenger']],[word[left[0]],word[right[0]]],group)
        if example['selection']=='Featured application':
            equal('named case selection',app,{'CG02':'APP-00037759','CG18':'APP-00040465'}[group],group)
        else:
            equal('narrative account transition',[example['baseline'],example['challenger']],[p['from'],p['to']],group)
            equal('example ID equals matrix first case',app,v['examples'][p['from']][p['to']],group)
        equal('narrative account offers',example['principal'],[left[1],right[1]],group)
        equal('narrative account reasons',example['reason'],[word[left[5]],word[right[5]]],group)
        raw_source=srcset[src_pointer[manifest['runSource'][li]]]
        equal('narrative account input',example['product'],word[raw_source[0]],group)
        equal('narrative account input',example['request'],raw_source[5],group)
        sampled_cases[group]=[app,example['baseline'],example['challenger']]
    return {'status':'pass','checks_by_type':dict(checks),'total_checks':sum(checks.values()),
            'narrative_case_ids_and_observed_outcomes':sampled_cases,
            'hashes':{p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in (site/'campaign.json',site/'narratives.json',receipt_file)}}

if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    for param in ('cds','receipt','site','output'):
        parser.add_argument('--'+param,type=Path,required=True)
    args=parser.parse_args()
    result=audit(args.site,args.receipt,args.cds)
    args.output.write_text(json.dumps(result,indent=2,sort_keys=True)+'\n')
    print(result['status'],result['total_checks'])
