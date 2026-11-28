"""Replay each matched strategy pair and all combinations of its changed policy families.

Python 3.10+ and NumPy are required. Use the pinned CDS checkout and a separate output.
python reproduction/verify_all_policy_drivers.py PATH_TO_CDS --output all_policy_drivers.json
"""
import argparse
import base64
import json
from collections import Counter, defaultdict
from pathlib import Path

import numpy as np

from audit.check_cg06_rule import DIGESTS, MANIFEST, M1, PIN, RAW, SNAP, SQL, require, source_url
from audit.replay_policy_routes import (
    BANDS, CONSTANTS, DECISIONS, FAMILIES, N, PRODUCTS, ROUTES, ROUTE_DECISION, available_settings,
    compute, expand, get_inputs, load_archive, same,
)

POLICY_SCOPE = ('The replay changes registered policy families on the same synthetic application. It tests the '
                'final decision, the routing path and resolution, and the amount offered. Within each family, '
                'the configured limits and their review buffers move together.')
STABLE_SCOPE = ('The original inputs reproduce both decisions, routing paths and offer amounts. '
                'A stated trigger is supporting evidence for that route. Other triggers may also apply.')
RESIDUAL_SCOPE = (STABLE_SCOPE + ' The ten recorded output fields were also compared directly. The explanation '
                  'of a changed reason or another field follows its separate evidence.')
ROUTE_WITNESS = {
    1:'the full request met the approval rules',
    2:'the request or product limit set the feasible counteroffer ceiling',
    3:'the payment target set the feasible counteroffer ceiling',
    4:'the expected-loss cap set the feasible counteroffer ceiling',
    5:'the smaller offer rounded below the minimum viable amount',
    6:'the smaller offer would have equaled the original request',
    7:'the smaller offer failed the remaining feasibility tests',
    8:'a bankruptcy flag triggered the hard stop',
    9:'a major derogatory flag triggered the hard stop',
    10:'the recent delinquency count triggered the hard stop',
    11:'estimated default risk reached the decline cutoff',
    12:'debt relative to income reached the decline cutoff',
    13:'an amount below the product minimum routed the request to review',
    14:'extreme requested exposure routed the request to review',
    15:'a severe requested payment or loss routed the request to review',
    16:'estimated default risk was in the review band',
    17:'the requested payment triggered review',
    18:'debt relative to income triggered review',
    19:'the expected loss on the request triggered review',
    20:'a mixed credit profile triggered review',
    21:'a value near a policy cutoff triggered review',
    22:'additional credit or utilization signals triggered review',
    23:'the remaining review rules kept the case open',
}
SHORT_SCOPE = 'Verified against both recorded endpoints'
M1_SQL = M1 + '/src/module1_synthetic_application_risk_engine_v2.0.sql'


def witnesses(d,c,r,f):
    risk_review = (d['pd']>c['counteroffer_max_estimated_pd_proxy']) & (d['pd']<c['decline_min_estimated_pd_proxy'])
    pti_review = (d['pti']>c['product_approve_max_pti']) & (d['pti']<c['product_decline_min_pti'])
    dti_review = (d['dti']>c['approve_max_dti']) & (d['dti']<c['decline_min_dti'])
    loss_review = (d['requestEL']>c['product_approve_max_requested_el']) & (d['requestEL']<c['product_decline_min_requested_el'])
    binding_amount = np.abs(f['raw_offer'] - f['max_by_amount'])<1e-8
    binding_payment = np.abs(f['raw_offer'] - f['max_by_pti'])<1e-8
    failed = (r==2)|(r==3)
    return np.select([r==0,(r==1)&binding_amount,(r==1)&binding_payment,r==1,
        failed&(f['rounded']<f['minimum']-1e-8),failed&(f['rounded']>=d['request']),failed,
        (r==4)&d['bankrupt'],(r==4)&d['major'],r==4,r==5,r==6,(r==7)&f['below'],
        (r==7)&f['extreme'],r==7,(r==8)&risk_review,(r==8)&pti_review,(r==8)&dti_review,
        (r==8)&loss_review,(r==8)&f['mixed'],(r==8)&f['border'],(r==8)&f['supplemental']],
        list(range(1,23)),default=23).astype('uint8')


def masks_matching(choices, exact):
    """Mark inclusion-minimal successful sets. Two different minimum sets are kept."""
    success = np.stack(choices)
    any_subset = success.copy()
    minimal = np.zeros_like(success)
    for mask in range(1,len(choices)):
        proper = np.zeros(success.shape[1],dtype=bool)
        for bit in range(mask.bit_length()):
            if mask & (1<<bit):
                proper |= any_subset[mask^(1<<bit)]
        minimal[mask] = success[mask] & ~proper
        any_subset[mask] |= proper
    # For changed applications, swapping all the registered settings must reproduce the endpoint.
    require(np.all(any_subset[-1,exact]), 'No successful policy combination for a changed endpoint')
    return np.packbits(minimal,axis=0,bitorder='little').T.copy()


def words(x):
    if len(x) <= 1:
        return ''.join(x)
    return ', '.join(x[:-1])+' and '+x[-1]


def unpack_sets(packed, families):
    bits = np.unpackbits(np.frombuffer(packed,dtype='uint8'),bitorder='little')
    masks = [int(i) for i in np.flatnonzero(bits)]
    return [[name for i,name in enumerate(families) if m & (1<<i)] for m in masks]


def describe_sets(packed, families):
    sets = unpack_sets(packed, families)
    items = [words(setting_set) for setting_set in sets]
    require(items, 'Expected at least one successful policy substitution')
    if len(items)==1:
        return items[0], len(sets[0]) == 1
    return ' or '.join('('+v+')' for v in items), False


def caption(value):
    return value[:1].upper()+value[1:]


def rule_for(key,families):
    kind = key[0]
    if kind in ('decision','path','amount'):
        phrase, alone = describe_sets(key[1],families)
        target = {'decision':'decision','path':'routing path','amount':'offer amount'}[kind]
        connector = ' alone' if alone else ''
        if ' or ' in phrase:
            label = 'Alternative policy changes reproduced the '+target+': '+phrase
        else:
            label = caption(phrase)+connector+' reproduced the '+target
        detail = ('Starting with the baseline settings, '+phrase+connector+' reproduced the challenger decision, '
                  'final route and offer amount. Every smaller subset of each listed combination was also tested.')
        if kind=='decision' and key[2]!=key[1]:
            decision_only,_=describe_sets(key[2],families)
            detail += (' For the decision label alone, these were the smallest sufficient alternatives: '+
                       decision_only+'. The exact route and amount add a stricter test.')
        sets = unpack_sets(key[1],families)
        decision_only = unpack_sets(key[2],families) if kind=='decision' else []
        return {'label':label,'detail':detail,'scope':POLICY_SCOPE,'support':'policy-substitution',
                'result':kind,'minimal_setting_sets':sets,'decision_only_minimal_setting_sets':decision_only}
    _,wa,wb,field_group = key
    before,after = ROUTE_WITNESS[wa],ROUTE_WITNESS[wb]
    if wa == wb:
        label = caption(before)
        detail = 'Under both settings, '+before+'.'
    else:
        label = 'The route held with different supporting conditions: '+before+' / '+after
        detail = 'Under baseline, '+before+'. Under challenger, '+after+'.'
    if field_group:
        tag = {'reasons':'reason codes changed','economics':'other offer fields changed',
               'both':'reason codes and other offer fields changed'}[field_group]
        label += ' ('+tag+')'
        detail += ' The decision, final path and offer amount held. The archive shows that '+tag+'.'
    else:
        detail += ' All ten published outcomes and offer fields also matched.'
    return {'label':label,'detail':detail,'scope':RESIDUAL_SCOPE if field_group else STABLE_SCOPE,
            'support':'unchanged-route-with-other-changes' if field_group else 'unchanged-published-outputs',
            'result':'unchanged_with_other_changes' if field_group else 'unchanged_all_ten'}


def summaries(rule_ids, rules, subset):
    samples = np.flatnonzero(subset)
    if not len(samples):
        return {'count':0,'headline':'No matched applications followed this decision path.','detail':'',
                'result_counts':{},'patterns':[]}
    sliced=rule_ids[samples]
    codes,first,counts = np.unique(sliced,return_index=True,return_counts=True)
    by_result = Counter()
    entries = []
    for code,first_row,count in zip(codes,first,counts,strict=True):
        rule=rules[code]
        by_result[rule['result']]+=int(count)
        entries.append((int(code),{'label':rule['label'],'count':int(count),
                                   'example':f'APP-{int(samples[first_row])+1:08d}'}))
    entries.sort(key=lambda item:(-item[1]['count'],item[1]['label']))
    prefer = next(k for k in ('decision','path','amount','unchanged_with_other_changes','unchanged_all_ten') if by_result[k])
    code,top = next((code,entry) for code,entry in entries if rules[code]['result']==prefer)
    rule = rules[code]
    if prefer in ('decision','path','amount'):
        target={'decision':'final decision changed','path':'decision held and final route changed',
                'amount':'decision and route held and offer amount changed'}[prefer]
        count=by_result[prefer]
        alternatives=rule['minimal_setting_sets']
        expression=' or '.join(('('+words(group)+')') if len(alternatives)>1 else words(group) for group in alternatives)
        if len(alternatives)>1:
            headline=(f"Of {count:,} applications whose {target}, {top['count']:,} had several ways to reach "
                      f"the same challenger result under the tested settings.")
            detail=('The smallest sufficient combinations for this group were '+expression+'.')
        else:
            headline=(f"Of {count:,} applications whose {target}, {top['count']:,} shared the most frequent "
                      f"pattern. For those applications the only minimal set of tested changes that reproduced "
                      f"the recorded result was {expression}.")
            detail='The replay matched the final route and offer amount as well as the decision.'
        if prefer=='decision' and rule['decision_only_minimal_setting_sets']!=alternatives:
            simpler=' or '.join(words(s) for s in rule['decision_only_minimal_setting_sets'])
            detail+=' To reproduce just the decision label in that group, the smallest sufficient alternatives were '+simpler+'.'
    elif prefer=='unchanged_with_other_changes':
        headline=f"The decision, route and amount held for {by_result[prefer]:,} applications with other recorded field changes."
        detail=f"The most frequent explanation covered {top['count']:,} applications. "+rule['detail']
    else:
        headline=f"All ten reported outcomes and offer fields stayed the same for {len(samples):,} applications."
        detail=f"For {top['count']:,} of them, "+rule['detail'][:1].lower()+rule['detail'][1:]
    detail+=f" The distribution below accounts for all {len(samples):,} matched applications."
    return {'count':int(len(samples)),'headline':headline,'detail':detail,'result_counts':dict(by_result),
            'patterns':[entry for code,entry in entries]}


def changed_parameters(old,new,families):
    result={}
    for family in families:
        items=[]
        for name in FAMILIES[family]:
            a,b=old[name],new[name]
            if same(a,b):
                continue
            if isinstance(a,np.ndarray):
                for i,p in enumerate(PRODUCTS):
                    if a[i]!=b[i]:
                        items.append({'field':name,'product':p,'baseline':a[i].item(),'challenger':b[i].item()})
            else:
                items.append({'field':name,'baseline':a,'challenger':b})
        result[family]=items
    return result


def audit_pair(gid, root_data, features, original_settings):
    manifest, _, original_paths, original_amounts, field_masks = root_data
    i,j = manifest['groups'][gid]
    keys = [manifest['runs'][side] for side in (i,j)]
    b, c = [original_settings[k] for k in keys]
    require(all(same(b[k],c[k]) for k in CONSTANTS), 'A constant requires explicit family attribution')
    changed = [name for name,params in FAMILIES.items() if any(not same(b[k],c[k]) for k in params)]
    x, y = [expand(config,features['product']) for config in (b,c)]
    rb,ab,fb = compute(features,x,return_details=True)
    rc,ac,fc = compute(features,y,return_details=True)
    for actual, reference, label in ((rb,original_paths[i],'baseline routing'),(rc,original_paths[j],'challenger routing'),
                                     (ab,original_amounts[i],'baseline amount'),(ac,original_amounts[j],'challenger amount')):
        discrepancy = np.flatnonzero(actual!=reference)
        require(not discrepancy.size, f'{gid} {label} mismatch on {len(discrepancy)} rows: {discrepancy[:5]+1}')
    left,right = ROUTE_DECISION[rb],ROUTE_DECISION[rc]
    moved = left!=right
    path_changed = rb!=rc
    amount_changed = ab!=ac
    changed_endpoint = path_changed|amount_changed
    terms_other = (field_masks[gid] & (4|8|16))!=0
    reasons_other = (field_masks[gid] & (32|64|128))!=0
    no_other = ~(reasons_other | terms_other)
    require(np.all((field_masks[gid]==0)==(~changed_endpoint&no_other)), 'Ten-field comparisons do not reconcile')
    endpoint_masks, decision_masks = [], []
    for mask in range(1<<len(changed)):
        if mask == 0:
            rt,am = rb,ab
        elif mask == (1<<len(changed))-1:
            rt,am = rc,ac
        else:
            hybrid = x.copy()
            for bit, family in enumerate(changed):
                if mask&(1<<bit):
                    for k in FAMILIES[family]:
                        hybrid[k] = y[k]
            rt,am = compute(features,hybrid)
        endpoint_masks.append((rt==rc)&(am==ac))
        decision_masks.append(ROUTE_DECISION[rt]==right)
    ekeys = masks_matching(endpoint_masks,changed_endpoint)
    dkeys = masks_matching(decision_masks,moved)
    w1,w2 = witnesses(features,x,rb,fb), witnesses(features,y,rc,fc)
    actual_codes=np.empty(N,dtype='uint16')
    ids,rules = {},[]
    changed_kind=Counter()
    for n in range(N):
        if changed_endpoint[n]:
            k = 'decision' if moved[n] else ('path' if path_changed[n] else 'amount')
            key = (k,ekeys[n].tobytes(),dkeys[n].tobytes() if moved[n] else b'')
        else:
            other = ('both' if reasons_other[n] and terms_other[n] else 'reasons' if reasons_other[n] else
                     'economics' if terms_other[n] else '')
            key = ('stable',int(w1[n]),int(w2[n]),other)
            k = 'unchanged_with_other_changes' if other else 'unchanged_all_ten'
        changed_kind[k]+=1
        if key not in ids:
            ids[key]=len(rules)
            rule = rule_for(key,changed)
            # Same primary attribution can have a different minimal set for the decision label alone.
            if key[0]=='decision' and key[1]!=key[2]:
                extra,_ = describe_sets(key[2],changed)
                rule['label'] += ' (decision alone: '+extra+')'
            rules.append(rule)
        actual_codes[n]=ids[key]
    require(len(set(r['label'] for r in rules))==len(rules),'Rule labels should be unique for decoding')
    totals=summaries(actual_codes,rules,np.ones(N,dtype=bool))
    cells = {a:{b:summaries(actual_codes,rules,(left==l)&(right==r))
                for r,b in enumerate(DECISIONS)} for l,a in enumerate(DECISIONS)}
    return {'source':manifest['sources'][manifest['runSource'][i]],'baseline':keys[0],'challenger':keys[1],
            'scope':POLICY_SCOPE,'tested_policy_families':changed,'tested_family_combinations':1<<len(changed),
            'changed_parameters_by_family':changed_parameters(b,c,changed),
            'reconciled_application_counts':dict(changed_kind),'portfolio':totals,'cells':cells,'rules':rules,
            'app_codes':base64.b64encode(actual_codes.astype('<u2').tobytes()).decode('ascii')}


def run(cds):
    data=load_archive(cds)
    manifest,sources = data[:2]
    settings=available_settings(cds)
    grouped=defaultdict(list)
    for gid,(left,right) in manifest['groups'].items():
        source = manifest['runSource'][left]
        require(source==manifest['runSource'][right], gid+' joins distinct cohorts')
        grouped[source].append(gid)
    groups = {}
    for src,pairs in sorted(grouped.items()):
        features=get_inputs(manifest,sources,src)
        for gid in sorted(pairs):
            groups[gid]=audit_pair(gid,data,features,settings)
            print(gid,len(groups[gid]['rules']),'patterns;',groups[gid]['tested_family_combinations'],'parameter combinations',flush=True)
    return {
        'source_revision':PIN,'source_input_sha256':DIGESTS,'application_count':sum(g['portfolio']['count'] for g in groups.values()),
        'paired_side_checks':2*N*len(groups),'endpoint_disagreements':0,
        'replayed_fields':['decision_outcome','decision_path','decision_resolution_source','approved_amount'],
        'app_code_format':'Base64, unsigned 16-bit little-endian, sequence minus one. Each code indexes the group rules array.',
        'sources':{'recorded_inputs_and_outputs':source_url(MANIFEST), 'original_settings':source_url(SNAP),
                   'baseline_input_ledger':source_url(RAW), 'source_generator':source_url(M1_SQL),
                   'review_and_risk_rules':source_url(SQL,'#L11255-L11406'), 'route_priority':source_url(SQL,'#L17080-L17105'),
                   'size_and_feasibility':source_url(SQL,'#L19801-L19919'),'final_resolution':source_url(SQL,'#L23127-L23294')},
        'groups':dict(sorted(groups.items())), 'scope':POLICY_SCOPE,
        'setting_family_columns':FAMILIES,'recovered_gate_fields':['utilization_rate','delinquency_count_12m','major_derogatory_flag','bankruptcy_flag'],
        'checks':'Each of the 500 source shards and the registered settings match their pinned hashes. All observed endpoints match independently generated SQL route and amount values. Recorded decisions were reserved for checking. Retained states and reason-only changes are identified separately.'}


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('cds_checkout',type=Path)
    p.add_argument('--output',type=Path,required=True)
    args=p.parse_args()
    out=args.output.resolve()
    require(not out.is_relative_to(args.cds_checkout.resolve()) and out.suffix=='.json','Choose a JSON path outside the CDS source checkout')
    result=run(args.cds_checkout)
    tmp=out.with_suffix('.tmp')
    tmp.write_text(json.dumps(result,sort_keys=True,separators=(',',':'),ensure_ascii=False)+'\n',encoding='utf-8')
    tmp.replace(out)


if __name__=='__main__':
    main()
