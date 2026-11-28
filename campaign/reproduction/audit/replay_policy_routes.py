"""Replay the pinned CDS policy tables on the original synthetic applications.

These functions reproduce SQL sections 5–9. Reason ranking is a later stage.
NumPy handles the separate application vectors for each registered source cohort.
"""
import csv
import gzip
import io
import json
from pathlib import Path

import numpy as np

from .check_cg06_rule import MANIFEST, SNAP, SQL, checked_source, digest, require
from .recover_gate_fields import rebuild_gate_fields

N = 50000
PRODUCTS = ('AUTO_LOAN','HELOC','MORTGAGE','REVOLVING_LINE','UNSECURED_PERSONAL_LOAN')
BANDS = ('DEEP_SUBPRIME','SUBPRIME','NEAR_PRIME','PRIME','SUPER_PRIME')
ROUTES = ('APPROVE_AS_REQUESTED','COUNTEROFFER_FEASIBLE','COUNTEROFFER_NOT_FEASIBLE_REVIEW',
          'COUNTEROFFER_NOT_FEASIBLE_DECLINE','HARD_POLICY_STOP','SEVERE_SYNTHETIC_RISK',
          'SEVERE_DTI_CAPACITY','SEVERE_REQUESTED_STRUCTURE_REVIEW','MANUAL_REVIEW_CANDIDATE',
          'RESIDUAL_STRATEGY_REVIEW')
DECISIONS = ('APPROVE','COUNTEROFFER','MANUAL_REVIEW','DECLINE')
ROUTE_DECISION = np.array([0,1,2,3,3,3,3,2,2,2], dtype=np.uint8)
RESOLUTIONS = ('PRELIMINARY_APPROVE_ROUTE','COUNTEROFFER_FEASIBILITY_PASSED',
               'COUNTEROFFER_FEASIBILITY_FAILED_TO_REVIEW','COUNTEROFFER_FEASIBILITY_FAILED_TO_DECLINE',
               'PRELIMINARY_DECLINE_ROUTE','PRELIMINARY_DECLINE_ROUTE','PRELIMINARY_DECLINE_ROUTE',
               'PRELIMINARY_MANUAL_REVIEW_ROUTE','PRELIMINARY_MANUAL_REVIEW_ROUTE','PRELIMINARY_MANUAL_REVIEW_ROUTE')
# Move registered thresholds as a family. Global reference PTI is not the product's operative PTI.
FAMILIES = {
    'modeled default-risk limits': ('approve_max_estimated_pd_proxy','counteroffer_max_estimated_pd_proxy',
                                    'review_max_estimated_pd_proxy','decline_min_estimated_pd_proxy'),
    'debt-to-income limits': ('approve_max_dti','review_max_dti','decline_min_dti'),
    'requested payment limits': ('product_approve_max_pti','product_review_max_pti','product_decline_min_pti'),
    'product amount limit': ('product_min_approved_amount','product_max_approved_amount'),
    'requested-loss limits': ('product_approve_max_requested_el','product_review_max_requested_el',
                              'product_decline_min_requested_el'),
    'counteroffer sizing rules': ('counteroffer_target_pti','product_approved_el_cap','product_min_counteroffer_pct',
                                  'product_max_exposure_reduction_pct','approved_amount_rounding_increment'),
    'expanded counteroffer eligibility': ('aggressive_counteroffer_expansion_enabled',
        'severe_requested_structure_counteroffer_override_enabled','exposure_extreme_counteroffer_override_enabled',
        'exposure_policy_stop_counteroffer_override_enabled','requested_pti_decline_counteroffer_override_enabled',
        'requested_el_decline_counteroffer_override_enabled'),
    'failed-offer destination': ('failed_counteroffer_resolution',),
}
CONSTANTS = ('bankruptcy_policy_stop_enabled','major_derogatory_policy_stop_enabled',
             'severe_delinquency_policy_stop_enabled','severe_delinquency_count_threshold',
             'high_utilization_review_enabled','high_utilization_review_threshold','low_score_review_enabled',
             'low_score_review_threshold','borderline_threshold_buffer_pct','counteroffer_allowed_flag',
             'manual_review_allowed_flag')
FIELD_SET = set(CONSTANTS).union(*(set(values) for values in FAMILIES.values()))


def available_settings(root):
    rows = csv.DictReader(io.StringIO(checked_source(root, SNAP)))
    result = {}
    for row in rows:
        global_values = json.loads(row['strategy_params_jsonb'])
        products = {p['product_type']:p for p in json.loads(row['product_policy_params_jsonb'])}
        require(set(products) == set(PRODUCTS), 'Unexpected product coverage')
        configs = {}
        for k in FIELD_SET:
            if k in global_values:
                configs[k] = global_values[k]
            else:
                configs[k] = np.array([products[p][k] for p in PRODUCTS])
        result[row['module2_run_id']] = configs
    return result


def load_archive(root):
    checked_source(root, SQL)
    m = json.loads(checked_source(root, MANIFEST))
    sources = np.empty((len(m['sources']),len(m['sourceFields']),N),dtype='float64')
    path = np.empty((len(m['runs']),N),dtype='uint8')
    cents = np.empty((len(m['runs']),N),dtype='int64')
    change_mask = {g:np.empty(N,dtype='uint16') for g in m['groups']}
    count = 0
    for s in m['shards']:
        packed = (root/'site/data/full'/s['file']).read_bytes()
        require(digest(packed) == s['sha256'], 'Incorrect data shard')
        sh = json.loads(gzip.decompress(packed))
        require(sh['first'] == s['first'] == count+1 and s['last'] == count+len(sh['rows']), 'Shard range mismatch')
        words = sh['words']
        for profiles, sidx, outcomes, oidx in sh['rows']:
            for v in profiles:
                v[0] = PRODUCTS.index(words[v[0]])
                v[1] = BANDS.index(words[v[1]])
            sources[:,:,count] = np.asarray(profiles)[sidx]
            paths = []
            amounts = []
            for v in outcomes:
                rt = ROUTES.index(words[v[8]])
                require(words[v[0]] == DECISIONS[ROUTE_DECISION[rt]] and words[v[9]] == RESOLUTIONS[rt],
                        'Archived final path and decision/resolution disagree')
                paths.append(rt)
                amounts.append(-1 if v[1] is None else round(v[1]*100))
            path[:,count] = np.asarray(paths)[oidx]
            cents[:,count] = np.asarray(amounts)[oidx]
            by_pair = {}
            for g,(left,right) in m['groups'].items():
                pair = oidx[left],oidx[right]
                if pair not in by_pair:
                    a,b = (outcomes[k] for k in pair)
                    by_pair[pair] = sum(1 << ix for ix,(u,v) in enumerate(zip(a,b,strict=True)) if u != v)
                change_mask[g][count] = by_pair[pair]
            count += 1
    require(count == N and len(m['shards']) == 500, 'Campaign lookup incomplete')
    return m, sources, path, cents, change_mask


def get_inputs(manifest, sources, source):
    d = dict(zip(manifest['sourceFields'],sources[source],strict=True))
    d['product'] = d['product'].astype('int8')
    d['band'] = d['band'].astype('int8')
    gates = np.empty((4,N),dtype='float64')
    for i, band in enumerate(d['band']):
        values = rebuild_gate_fields(i+1, BANDS[band], manifest['sources'][source])
        gates[:,i] = (values['major_derogatory_flag'], values['bankruptcy_flag'],
                      values['delinquency_count_12m'], values['utilization_rate'])
    d.update(major=gates[0].astype(bool), bankrupt=gates[1].astype(bool), delinquencies=gates[2], util=gates[3])
    return d


def same(a,b):
    return np.array_equal(a,b)


def expand(config, products):
    return {k:v[products] if isinstance(v,np.ndarray) else v for k,v in config.items()}


def near(value, bound, buffer):
    return np.abs(value-bound) <= np.maximum(bound*buffer,0.000001) + 1e-11


def compute(d,c, return_details=False):
    """Return final path and amount for all applications under an actual or hybrid policy."""
    risk, dti, pti, request, loss, lgd = (d[k] for k in ('pd','dti','pti','request','requestEL','lgd'))
    a, risk_counter, _, risk_stop = (c[k] for k in FAMILIES['modeled default-risk limits'])
    d0,d1,d2 = (c[k] for k in FAMILIES['debt-to-income limits'])
    p0,p1,p2 = (c[k] for k in FAMILIES['requested payment limits'])
    low,cap = (c[k] for k in FAMILIES['product amount limit'])
    l0,l1,l2 = (c[k] for k in FAMILIES['requested-loss limits'])
    hard = ((c['bankruptcy_policy_stop_enabled'] & d['bankrupt']) |
            (c['major_derogatory_policy_stop_enabled'] & d['major']) |
            (c['severe_delinquency_policy_stop_enabled'] & (d['delinquencies'] >= c['severe_delinquency_count_threshold'])))
    extreme = request > 1.5*cap
    below = request < low
    prod_stop = extreme | below
    risk_ref = (risk>a) & (risk<=risk_counter)
    amount_ref = (request>cap) & ~extreme
    normal = ~prod_stop & (risk_ref | (pti>p0) | amount_ref | (loss>l0))
    expand_allowed = c['aggressive_counteroffer_expansion_enabled'] & c['severe_requested_structure_counteroffer_override_enabled']
    special = expand_allowed & ~below & ((c['exposure_extreme_counteroffer_override_enabled'] & extreme) |
        (c['exposure_policy_stop_counteroffer_override_enabled'] & prod_stop) |
        (c['requested_pti_decline_counteroffer_override_enabled'] & (pti>=p2)) |
        (c['requested_el_decline_counteroffer_override_enabled'] & (loss>=l2)))
    test = c['counteroffer_allowed_flag'] & (normal | special)
    severe = (pti>=p2) | (loss>=l2) | prod_stop
    clean = (risk<=a) & (pti<=p0) & (dti<=d0) & (loss<=l0) & (request>=low) & (request<=cap)
    supplemental = ((c['high_utilization_review_enabled'] & (d['util']>=c['high_utilization_review_threshold'])) |
                    (c['low_score_review_enabled'] & (d['score']<=c['low_score_review_threshold'])))
    # For non-severe, non-counteroffer rows, compute the actual remaining manual-review flags.
    mixed = (((d['band']>=3) & (pti>p1)) | ((d['band']<=1) & (pti<=p0)) |
             ((request>cap) & (risk<=a)) | ((risk>risk_counter) & (request<=low)) |
             ((dti>d1) & (pti<=p0)))
    border = np.zeros(len(request), dtype=bool)
    for v, names in ((risk,FAMILIES['modeled default-risk limits']),(dti,FAMILIES['debt-to-income limits']),
                     (pti,FAMILIES['requested payment limits']),(request,FAMILIES['product amount limit']),
                     (loss,FAMILIES['requested-loss limits'])):
        for k in names:
            border |= near(v,c[k],c['borderline_threshold_buffer_pct'])
    review = c['manual_review_allowed_flag'] & (((risk>risk_counter) & (risk<risk_stop)) |
             ((pti>p0) & (pti<p2)) | ((dti>d0) & (dti<d2)) | ((loss>l0) & (loss<l2)) |
             mixed | border | supplemental)
    # Use the same conservative upper bound, downward round, then test the reduced offer.
    target, loss_cap, pct, reduction, step = (c[k] for k in FAMILIES['counteroffer sizing rules'])
    max_by_amount = np.minimum(request,cap)
    max_by_pti = np.divide(request*target,pti,out=request.copy(),where=pti>0)
    max_by_loss = np.divide(loss_cap,risk*lgd,out=max_by_amount.copy(),where=(risk*lgd)>0)
    raw_offer = np.minimum(np.minimum(max_by_amount, max_by_pti),max_by_loss)
    rounded = np.floor(raw_offer/step+1e-11)*step
    minimum = np.maximum(np.maximum(low,request*pct),request*(1-reduction))
    viable = (rounded>0) & (rounded<request) & (rounded>=minimum-1e-8) & (rounded<=cap) & (
              pti*rounded/request<=target+1e-12) & (rounded*risk*lgd<=loss_cap+1e-8)
    failed_route = 2 if c['failed_counteroffer_resolution']=='MANUAL_REVIEW' else 3
    route = np.select([hard, risk>=risk_stop, dti>=d2, test & viable, test, severe, review, clean],
                      [4,5,6,1,failed_route,7,8,0],default=9).astype('uint8')
    amounts = np.select([route==0,route==1,ROUTE_DECISION[route]==3],[request,rounded,0.],default=-0.01)
    cents = np.rint(amounts*100).astype('int64')
    if return_details:
        evidence = dict(hard=hard, extreme=extreme, below=below, prod_stop=prod_stop, risk_ref=risk_ref,
                        amount_ref=amount_ref, normal=normal, special=special, test=test, severe=severe, clean=clean,
                        supplemental=supplemental, mixed=mixed, border=border, review=review,
                        max_by_amount=max_by_amount, max_by_pti=max_by_pti, max_by_loss=max_by_loss,
                        raw_offer=raw_offer, rounded=rounded, minimum=minimum, viable=viable)
        return route,cents,evidence
    return route,cents
