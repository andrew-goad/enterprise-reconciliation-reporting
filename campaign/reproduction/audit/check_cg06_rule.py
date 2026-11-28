"""Test the CG06 change in failed-counteroffer routing, starting with Module 1 inputs.

Run with Python 3.10+ and a checkout of the pinned CDS repository.
python check_cg06_rule.py PATH_TO_CDS --output cg06_rule_check.json
Optional --application prints the computed test for one input. A receipt goes to
a location outside the source checkout. Expectations are formed before loading
the archived decisions. A discrepancy is reported and returns a nonzero status.
"""
import argparse
import base64
import csv
from collections import Counter
from decimal import Decimal as D
import gzip
import hashlib
import io
import json
from pathlib import Path
from urllib.parse import quote

PIN = 'ebd2b8e57f26d5ecc879690c1f513e347ce013dc'
M1 = 'Module_1_Synthetic_Application_&_Risk_Modeling_Engine/v2.0'
M2 = 'Module_2_Credit_Policy_Strategy_&_Decision_Outcome_Simulation_Engine/v1.0'
RAW = M1 + '/outputs/module1_synthetic_application_risk_engine_v2.0_OUTPUT_synthetic_applications.csv'
SNAP = M2 + '/outputs/module2_credit_policy_strategy_decision_outcome_simulation_engine_v1.0_OUTPUT_strategy_run_parameter_snapshot.csv'
SQL = M2 + '/src/module2_credit_policy_strategy_decision_outcome_simulation_engine_v1.0.sql'
MANIFEST = 'site/data/full/manifest.json'
DIGESTS = {RAW:'acb9ff4dc23d5d9b034c419b6545a517dc7879051eb64e5321518f4918d486ce',
           SNAP:'7805e3388b5618e3e43a7225de3bdd95068574d3cab4499ec0fa16c4f645dafa',
           SQL:'5620d2e6b309c06000364b95a8c20cb2b141853b9cfc61faf29c9d741a83cf07',
           MANIFEST:'f75d8c848d1a285844d796d293eb7ae3b44bcbd8442d0d3282329332d07dc934'}
META = {'strategy_name','module2_run_id','strategy_run_id','strategy_run_ts',
        'run_sequence_number','strategy_family_code','strategy_profile_code','strategy_profile_description'}
OUTCOMES = ('APPROVE','COUNTEROFFER','MANUAL_REVIEW','DECLINE')
OFFERS = {'APPROVE','COUNTEROFFER'}
NO_CHANGE = 'No decision change expected'
CHANGE = 'Review to decline expected'


def require(test, message):
    if not test:
        raise ValueError(message)


def digest(data):
    return hashlib.sha256(data).hexdigest()


def checked_source(root, name):
    raw = (root/name).read_bytes()
    # Git can translate CRLF in a text checkout. Pin the original content either way.
    if digest(raw) != DIGESTS[name]:
        lf = raw.replace(b'\r\n', b'\n')
        raw = next((version for version in (lf, lf.replace(b'\n', b'\r\n'))
                    if digest(version) == DIGESTS[name]), b'')
    require(raw, f'Published input mismatch: {name}')
    return raw.decode('utf-8-sig')


def policy(root):
    rows = {r['module2_run_id']:r for r in csv.DictReader(io.StringIO(checked_source(root,SNAP)))}
    b, c = (rows[k] for k in ('M2-01','M2-07'))
    b_parameters, c_parameters = (json.loads(r['strategy_params_jsonb'], parse_float=D) for r in (b,c))
    differences = {k for k in b_parameters.keys() | c_parameters.keys() if b_parameters.get(k) != c_parameters.get(k)}
    require(differences == META | {'failed_counteroffer_resolution'}, 'Unexpected parameter difference')
    require((b_parameters['failed_counteroffer_resolution'], c_parameters['failed_counteroffer_resolution'])
            == ('MANUAL_REVIEW','DECLINE'), 'Unexpected failed-counteroffer dispositions')
    products, c_products = (json.loads(r['product_policy_params_jsonb'], parse_float=D) for r in (b,c))
    require(products == c_products and len(products)==5, 'Product rules differ')
    require(not b_parameters['aggressive_counteroffer_expansion_enabled'], 'New override would need review')
    checked_source(root, SQL)
    return b_parameters, {p['product_type']:p for p in products}


def expected_scope(row, s, p):
    """Apply common candidacy, amount bounds, rounding and post-rounding tests."""
    request, pti, dti = (D(row[k]) for k in ('requested_amount','payment_to_income_ratio','debt_to_income_ratio'))
    pd, lgd, expected_loss = (D(row[k]) for k in ('estimated_pd','estimated_lgd','expected_loss_amount'))
    floor, cap = p['product_min_approved_amount'], p['product_max_approved_amount']
    require(request > 0 and pti >= 0 and pd >= 0 and lgd >= 0, 'Invalid source value')
    hard_stop = ((s['bankruptcy_policy_stop_enabled'] and row['bankruptcy_flag'] == 'true') or
                 (s['major_derogatory_policy_stop_enabled'] and row['major_derogatory_flag'] == 'true') or
                 (s['severe_delinquency_policy_stop_enabled'] and
                  int(row['delinquency_count_12m']) >= s['severe_delinquency_count_threshold']))
    blocked = (hard_stop or pd >= s['decline_min_estimated_pd_proxy'] or dti >= s['decline_min_dti']
               or request < floor or request > cap * D('1.5') or not p['counteroffer_allowed_flag'])
    triggers = [name for name,active in (
        ('risk band', s['approve_max_estimated_pd_proxy'] < pd <= s['counteroffer_max_estimated_pd_proxy']),
        ('payment burden', pti > p['product_approve_max_pti']), ('product cap', request > cap),
        ('requested expected loss', expected_loss > p['product_approve_max_requested_el'])) if active]
    if blocked or not triggers:
        return {'route':'outside_counteroffer_test','target':False}

    limits = {'request or product cap':min(request,cap),
              'payment target':request * p['counteroffer_target_pti']/pti if pti else request,
              'expected loss cap':p['product_approved_el_cap']/(pd*lgd) if pd*lgd else min(request,cap)}
    ceiling = min(limits.values())
    inc = p['approved_amount_rounding_increment']
    rounded = (ceiling//inc)*inc
    minimum = max(floor, request*p['product_min_counteroffer_pct'], request*(1-p['product_max_exposure_reduction_pct']))
    checks = {'positive offer':rounded>0, 'below requested amount':rounded<request,
              'minimum viable offer':rounded>=minimum, 'within product cap':rounded<=cap,
              'within payment target':pti*rounded/request<=p['counteroffer_target_pti'],
              'within loss cap':rounded*pd*lgd<=p['product_approved_el_cap']}
    failed = [k for k,ok in checks.items() if not ok]
    return {'route':'failed_counteroffer' if failed else 'feasible_counteroffer', 'target':bool(failed),
            'request':str(request), 'triggers':triggers,
            'binding_limit':[k for k,v in limits.items() if v==ceiling],
            'unrounded_ceiling':str(ceiling), 'increment':str(inc),
            'rounded_ceiling':str(rounded), 'minimum_viable':str(minimum), 'failed_tests':failed}


def classify(target, before, after):
    if before == after:
        return 'expected_but_missing' if target else 'unchanged_as_expected'
    if not target:
        return 'unexpected_change'
    return 'expected_and_observed' if (before,after)==('MANUAL_REVIEW','DECLINE') else 'wrong_transition'


def expected_ledger(root):
    strategy, products = policy(root)
    by_id = {}
    for r in csv.DictReader(io.StringIO(checked_source(root,RAW))):
        n = int(r['application_seq'])
        require(r['application_id'] == f'APP-{n:08d}' and n not in by_id, 'Duplicate or invalid source key')
        require((r['scenario_set_name'],r['scenario_name'],r['population_id'])==
                ('MODULE1_V2_BASELINE_SET','BASELINE_V2','BASE_POPULATION_V1'),'Unexpected source population')
        by_id[n]=expected_scope(r,strategy,products[r['product_type']])
    require(set(by_id)==set(range(1,50001)), 'Incomplete expected ledger')
    return by_id


def archived_pairs(root):
    m = json.loads(checked_source(root,MANIFEST))
    left, right = m['groups']['CG06']
    require((m['runs'][left],m['runs'][right]) == ('M2-01','M2-07'), 'Registry pair mismatch')
    require(m['runSource'][left] == m['runSource'][right] and m['sources'][m['runSource'][left]] == 'M1-01',
            'Source run mismatch')
    next_id=1
    for item in m['shards']:
        compressed=(root/'site/data/full'/item['file']).read_bytes()
        require(digest(compressed)==item['sha256'], 'Unverified shard')
        shard=json.loads(gzip.decompress(compressed),parse_float=D)
        require(shard['first']==next_id==item['first'] and len(shard['rows'])==item['last']-next_id+1,
                'Archived key sequence mismatch')
        for _, _, outcomes, refs in shard['rows']:
            def read(i):
                vals=outcomes[refs[i]]
                return {k:shard['words'][v] if v is not None and k in m['symbolFields'] else v
                        for k,v in zip(m['outcomeFields'],vals,strict=True)}
            yield next_id, read(left), read(right)
            next_id+=1
    require(next_id==50001, 'Incomplete archived decision ledger')


def source_url(path, anchor=''):
    return 'https://github.com/andrew-goad/credit_decisioning_strategy/blob/'+PIN+'/'+quote(path,safe='/')+anchor


def check(root, individual=None, observed_reader=archived_pairs, changed_traces=None):
    expected=expected_ledger(root)
    counts=Counter(dict.fromkeys(['applications','counteroffers_tested','feasible_counteroffers','expected_change',
                    'expected_no_change','expected_and_observed','expected_but_missing','unexpected_change',
                    'wrong_transition','unchanged_as_expected','offer_membership_changed',
                    'offer_economics_changed','untargeted_output_changed'],0))
    bad,examples={},{}
    limits, failure_tests, paired_causes = Counter(), Counter(), Counter()
    transitions = Counter()
    target_bits=bytearray((len(expected)+7)//8)
    for n,b,c in observed_reader(root):
        raw=expected[n]
        if raw['target']:
            # Keep ties and multiple failed conditions as combinations. These mutually
            # exclusive observed combinations can be summed without double-counting.
            limit_name = ' + '.join(raw['binding_limit'])
            test_name = ' + '.join(raw['failed_tests'])
            limits[limit_name] += 1
            failure_tests[test_name] += 1
            paired_causes[f'{limit_name} | {test_name}'] += 1
            target_bits[(n-1)//8] |= 1 << ((n-1)%8)
        left,right=b['outcome'],c['outcome']
        require(left in OUTCOMES and right in OUTCOMES,'Unknown archived decision')
        status=classify(raw['target'],left,right)
        transitions[f'{left} to {right}']+=1
        counts['applications']+=1
        counts['counteroffers_tested']+=int(raw['route']!='outside_counteroffer_test')
        counts['feasible_counteroffers']+=int(raw['route']=='feasible_counteroffer')
        counts['expected_change' if raw['target'] else 'expected_no_change']+=1
        counts[status]+=1
        counts['offer_membership_changed']+=int((left in OFFERS)!=(right in OFFERS))
        counts['offer_economics_changed']+=int((left in OFFERS or right in OFFERS) and
                any(b[field]!=c[field] for field in ('approved','approvedEL','payment','pti')))
        counts['untargeted_output_changed']+=int(not raw['target'] and b!=c)
        named=f'APP-{n:08d}'
        if changed_traces is not None and raw['target']:
            changed_traces[named]={field:raw[field] for field in ('request','unrounded_ceiling',
                'rounded_ceiling','minimum_viable','increment','binding_limit','failed_tests')}
            changed_traces[named].update(expected_baseline='MANUAL_REVIEW',expected_challenger='DECLINE')
        detail={'application_id':named,'expected':CHANGE if raw['target'] else NO_CHANGE,'test':raw,
                'observed_baseline':left,'observed_challenger':right,
                'recorded_reasons':[b['primary'],c['primary']], 'result':status}
        if n==16:examples['unchanged_review']=detail
        if n==39:examples['expected_change']=detail
        if n==1:examples['expected_no_change']=detail
        if individual==named:examples['requested']=detail
        if status in {'expected_but_missing','unexpected_change','wrong_transition'}:
            bad[named]=status
    return {'group':'CG06','scope':'Expected decision transition under the single change in failed-counteroffer routing',
            'counts':dict(counts),'examples':examples,'exceptions':bad,'observed_decision_transitions':dict(transitions),
            'failed_cohort':{'denominator':counts['expected_change'],'binding_limit_combinations':dict(limits),
                             'failed_test_combinations':dict(failure_tests),'joint_combinations':dict(paired_causes)}, 
            'expected_change_mask':{'format':'base64, little-endian bits, bit (application sequence minus one)',
                                    'payload':base64.b64encode(target_bits).decode()},
            'source_revision':PIN,'source_sha256':DIGESTS,
            'sources':{'written_rule':source_url(SQL,'#L2625-L2644'),
                       'business_requirement':source_url(M2+'/docs/MODULE_2_BUSINESS_REQUIREMENTS.md','#L96-L104'),
                       'candidate_test':source_url(SQL,'#L14061-L14097'),
                       'feasibility_test':source_url(SQL,'#L19897-L19919'),
                       'parameter_cards':source_url(SNAP),'original_applications':source_url(RAW)},
            'evidence_boundary':'Expected membership is computed from original Module 1 inputs and policy settings before loading archived decisions. Unchanged means the disposition change should leave that decision alone. Its underlying credit decision is outside this test.',
            'provenance':'The public lookup uses a May 28 refreshed baseline and the original May 20 challenger. The cards document the original registered settings.'}


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('cds',type=Path)
    parser.add_argument('--output',type=Path,required=True)
    parser.add_argument('--application',help='Example APP-00000039')
    parser.add_argument('--changed-traces', type=Path, help='Write raw-input arithmetic for every expected change')
    args=parser.parse_args()
    require(not args.output.resolve().is_relative_to(args.cds.resolve()),'Choose an output outside the source checkout')
    if args.application:
        digits=args.application.removeprefix('APP-')
        require(len(digits)==8 and digits.isascii() and digits.isdigit() and args.application==
                f'APP-{int(digits):08d}' and 1<=int(digits)<=50000,'Application must be APP-00000001 to APP-00050000')
    if args.changed_traces:
        require(not args.changed_traces.resolve().is_relative_to(args.cds.resolve()),'Write traces outside source')
        require(args.output.resolve()!=args.changed_traces.resolve(),'Use separate paths for summary and traces')
    traces={} if args.changed_traces else None
    result=check(args.cds,args.application,changed_traces=traces)
    if args.changed_traces:
        require(len(traces)==result['counts']['expected_change'], 'Trace coverage mismatch')
        trace_bytes=(json.dumps(traces,separators=(',',':'))+'\n').encode('utf-8')
        args.changed_traces.write_bytes(trace_bytes)
        result['application_traces']={'rows':len(traces),'sha256':digest(trace_bytes)}
    args.output.write_text(json.dumps(result,indent=2)+'\n',encoding='utf-8')
    print(json.dumps(result['counts']))
    if args.application:
        print(json.dumps(result['examples']['requested'],indent=2))
    bad=result['counts']
    return int(any(bad[k] for k in ('expected_but_missing','unexpected_change','wrong_transition',
                                    'offer_economics_changed','offer_membership_changed','untargeted_output_changed')))

if __name__=='__main__':
    raise SystemExit(main())
