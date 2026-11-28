"""Reconstruct full-request approval for CG02, then test individual policy changes.

Python 3.10+, standard library. From the extracted kit:
python reproduction/verify_cg02_drivers.py PATH_TO_PINNED_CDS --output my_cg02_drivers.json
Use a separate output file outside the CDS checkout. The receipt includes the source revision.
"""
import argparse
import csv
import gzip
import io
import json
from collections import Counter, defaultdict
from decimal import Decimal as D
from itertools import combinations
from pathlib import Path

from audit.check_cg06_rule import (
    DIGESTS, MANIFEST, PIN, RAW, SNAP, SQL, checked_source, digest, expected_scope,
    require, source_url,
)


FIELDS = ('estimated_pd', 'debt_to_income_ratio', 'requested_amount', 'payment_to_income_ratio',
          'expected_loss_amount', 'utilization_rate')
KNOBS = ('default_risk_ceiling', 'debt_to_income_ceiling', 'product_amount_ceiling')
REASONS = {
    'COUNTEROFFER_ELEVATED_SYNTHETIC_RISK': 'risk',
    'COUNTEROFFER_PRODUCT_EXPOSURE_LIMIT': 'exposure',
    'COUNTEROFFER_AFFORDABILITY_ADJUSTMENT': 'affordability',
}
CHOICES = [ks for n in range(4) for ks in combinations(KNOBS, n)]


def policies(root):
    cards = {r['module2_run_id']: r for r in csv.DictReader(io.StringIO(checked_source(root, SNAP)))}
    result = []
    for key in ('M2-01', 'M2-03'):
        strategy = json.loads(cards[key]['strategy_params_jsonb'], parse_float=D)
        products = json.loads(cards[key]['product_policy_params_jsonb'], parse_float=D)
        require(len(products) == 5 and all(p['manual_review_allowed_flag'] for p in products),
                'Product configuration requires further review')
        require(not strategy['aggressive_counteroffer_expansion_enabled'], 'Unsupported override')
        result.append((strategy, {p['product_type']: p for p in products}))
    return result


def prepare(row):
    values = {k: D(row[k]) for k in FIELDS}
    values.update(product=row['product_type'], band=row['score_band'], score=int(row['credit_score']),
                  bankruptcy=row['bankruptcy_flag'] == 'true', major_derog=row['major_derogatory_flag'] == 'true',
                  delinquencies=int(row['delinquency_count_12m']))
    return values


def direct_blocks(row, strategy, product):
    return [name for name, active in (
        (KNOBS[0], row['estimated_pd'] > strategy['approve_max_estimated_pd_proxy']),
        (KNOBS[1], row['debt_to_income_ratio'] > strategy['approve_max_dti']),
        (KNOBS[2], row['requested_amount'] > product['product_max_approved_amount']),
        ('amount_below_product_minimum', row['requested_amount'] < product['product_min_approved_amount']),
        ('product_payment_burden', row['payment_to_income_ratio'] > product['product_approve_max_pti']),
        ('requested_expected_loss', row['expected_loss_amount'] > product['product_approve_max_requested_el']),
    ) if active]


def approval_blocks(row, strategy, product):
    """All tests on the SQL's clean approval branch for these two strategy snapshots."""
    blocks = direct_blocks(row, strategy, product)
    if blocks:
        return blocks
    if ((strategy['bankruptcy_policy_stop_enabled'] and row['bankruptcy']) or
        (strategy['major_derogatory_policy_stop_enabled'] and row['major_derog']) or
        (strategy['severe_delinquency_policy_stop_enabled'] and
         row['delinquencies'] >= strategy['severe_delinquency_count_threshold'])):
        blocks.append('hard_policy_stop')
    if ((strategy['high_utilization_review_enabled'] and
         row['utilization_rate'] >= strategy['high_utilization_review_threshold']) or
        (strategy['low_score_review_enabled'] and row['score'] <= strategy['low_score_review_threshold'])):
        blocks.append('supplemental_review')
    # Once all direct gates pass, weak credit with low/moderate PTI is the only
    # remaining mixed-signal branch in SQL lines 11256-11286.
    if row['band'] in ('SUBPRIME', 'DEEP_SUBPRIME'):
        blocks.append('mixed_signals')
    sources = [
        ('estimated_pd', strategy, ('approve_max_estimated_pd_proxy','counteroffer_max_estimated_pd_proxy',
                                   'review_max_estimated_pd_proxy','decline_min_estimated_pd_proxy')),
        ('debt_to_income_ratio', strategy, ('approve_max_dti', 'review_max_dti', 'decline_min_dti')),
        ('payment_to_income_ratio', product, ('product_approve_max_pti', 'product_review_max_pti',
                                             'product_decline_min_pti')),
        ('expected_loss_amount', product, ('product_approve_max_requested_el', 'product_review_max_requested_el',
                                         'product_decline_min_requested_el')),
        ('requested_amount', product, ('product_min_approved_amount', 'product_max_approved_amount')),
    ]
    for field, config, thresholds in sources:
        for name in thresholds:
            threshold = config[name]
            width = max(threshold * strategy['borderline_threshold_buffer_pct'], D('0.000001'))
            if abs(row[field] - threshold) <= width:
                blocks.append('near_' + name)
    return blocks


def archived_pairs(root):
    manifest = json.loads(checked_source(root, MANIFEST))
    left, right = manifest['groups']['CG02']
    require([manifest['runs'][k] for k in (left, right)] == ['M2-01','M2-03'], 'Wrong run pair')
    require([manifest['sources'][manifest['runSource'][k]] for k in (left,right)] == ['M1-01'] * 2,
            'Expected a shared original population')
    next_id = 1
    for item in manifest['shards']:
        data = (root/'site/data/full'/item['file']).read_bytes()
        require(digest(data) == item['sha256'], 'Lookup shard digest mismatch')
        shard = json.loads(gzip.decompress(data), parse_float=D)
        require(next_id == shard['first'] == item['first'] and
                len(shard['rows']) == item['last'] - next_id + 1, 'Incomplete lookup shard')
        for _, _, outcomes, refs in shard['rows']:
            pair = []
            for k in (left, right):
                values = outcomes[refs[k]]
                pair.append({field: shard['words'][v] if field in manifest['symbolFields'] and v is not None else v
                             for field, v in zip(manifest['outcomeFields'], values, strict=True)})
            yield next_id, *pair
            next_id += 1
    require(next_id == 50001, 'Lookup ledger has missing rows')


def policy_variants(b, c, product):
    sb, pb = b[0], b[1][product]
    sc, pc = c[0], c[1][product]
    variants = {}
    for keys in CHOICES:
        strategy, limits = sb.copy(), pb.copy()
        if KNOBS[0] in keys:
            strategy['approve_max_estimated_pd_proxy'] = sc['approve_max_estimated_pd_proxy']
        if KNOBS[1] in keys:
            strategy['approve_max_dti'] = sc['approve_max_dti']
        if KNOBS[2] in keys:
            limits['product_max_approved_amount'] = pc['product_max_approved_amount']
        variants[keys] = strategy, limits
    return variants


def label(keys):
    return ' + '.join(keys) if keys else 'none'


def run(root):
    checked_source(root, SQL)
    baseline, growth = policies(root)
    variants = {p: policy_variants(baseline, growth, p) for p in baseline[1]}
    policy_receipt = {
        'default_risk_ceilings': [baseline[0]['approve_max_estimated_pd_proxy'],
                                  growth[0]['approve_max_estimated_pd_proxy']],
        'debt_to_income_ceilings': [baseline[0]['approve_max_dti'], growth[0]['approve_max_dti']],
        'near_threshold_buffer_fraction': baseline[0]['borderline_threshold_buffer_pct'],
        'product_amount_ceilings': {p: [base['product_max_approved_amount'], growth[1][p]['product_max_approved_amount']]
                                    for p,base in baseline[1].items()},
    }
    observed = archived_pairs(root)
    raw = csv.DictReader(io.StringIO(checked_source(root, RAW)))
    full_approvals = Counter()
    reason_counts = Counter()
    direct, sufficient, binding = (defaultdict(Counter) for _ in range(3))
    minimal_counts, expected_sets_by_reason = Counter(), defaultdict(dict)
    examples, offers, approval_errors = {}, [D(0), D(0)], []
    seen = 0
    for raw_row, (seq, left, right) in zip(raw, observed, strict=True):
        app_id = f'APP-{seq:08d}'
        require(raw_row['application_id'] == app_id and int(raw_row['application_seq']) == seq,
                'Application source and lookup key mismatch')
        require(raw_row['scenario_name'] == 'BASELINE_V2' and raw_row['population_id'] == 'BASE_POPULATION_V1',
                'Wrong application population')
        row = prepare(raw_row)
        product = row['product']
        b = baseline[0], baseline[1][product]
        c = growth[0], growth[1][product]
        blocked = [approval_blocks(row, *b), approval_blocks(row, *c)]
        for name, observed_row, blocks in zip(('baseline','growth'), (left,right), blocked, strict=True):
            full_approvals[name] += int(not blocks)
            if (not blocks) != (observed_row['outcome'] == 'APPROVE'):
                approval_errors.append([app_id,name,blocks,observed_row['outcome']])
        seen += 1
        if (left['outcome'], right['outcome']) != ('COUNTEROFFER', 'APPROVE'):
            continue
        reason = REASONS[left['primary']]
        reason_counts[reason] += 1
        require(right['primary'] == 'APPROVED_AS_REQUESTED', 'Unexpected challenger reason')
        require(left['approved'] < right['approved'] == row['requested_amount'], 'Unexpected amounts')
        offers[0] += left['approved']
        offers[1] += right['approved']
        sizing = expected_scope(raw_row, *b)
        require(sizing.get('route') == 'feasible_counteroffer' and D(sizing['rounded_ceiling']) == left['approved'],
                f'Baseline amount or feasibility mismatch for {app_id}')
        binding[reason][label(sizing['binding_limit'])] += 1
        simple = direct_blocks(row, *b)
        direct[reason][label(simple)] += 1
        tests = {keys: approval_blocks(row, *params) for keys,params in variants[product].items()}
        sufficient_sets = [keys for keys in CHOICES if not tests[keys] and
                           not any(set(prev) < set(keys) and not tests[prev] for prev in CHOICES)]
        require(len(sufficient_sets) == 1, f'No unique smallest sufficient parameter set for {app_id}')
        minimal = sufficient_sets[0]
        sufficient[reason][label(minimal)] += 1
        minimal_counts[label(minimal)] += 1
        expected_sets_by_reason[reason].setdefault(label(minimal), app_id)
        if app_id in ('APP-00000011','APP-00000153','APP-00003204'):
            examples[app_id] = {
                'product': product, 'estimated_default_probability': row['estimated_pd'],
                'debt_to_income': row['debt_to_income_ratio'], 'payment_to_income': row['payment_to_income_ratio'],
                'requested_amount': row['requested_amount'], 'requested_expected_loss': row['expected_loss_amount'],
                'baseline_offer': left['approved'], 'growth_offer': right['approved'], 'baseline_primary':left['primary'],
                'baseline_direct_gates_exceeded': simple, 'baseline_counteroffer':sizing,
                'minimal_policy_changes_sufficient_for_full_approval':minimal,
            }
    require(not approval_errors, f'Full-approval discrepancy: {approval_errors[:6]} ({len(approval_errors)} total)')
    require(seen == 50000 and reason_counts == {'risk':989, 'exposure':398, 'affordability':23},
            'CG02 population/label totals differ')
    require(offers == [D('65288500'), D('66468068.69')], 'Group dollars differ')
    return {
        'source_revision':PIN, 'input_sha256':DIGESTS, 'shared_input':'M1-01', 'comparison':'CG02: M2-01 / M2-03',
        'sources':{'policy_cards':source_url(SNAP),'applications':source_url(RAW),'lookup_manifest':source_url(MANIFEST),
                   'review_buffers':source_url(SQL,'#L11345-L11406'), 'clean_approval':source_url(SQL,'#L14354-L14399'),
                   'candidate_and_review_routing':source_url(SQL,'#L17080-L17105'),
                   'final_approval':source_url(SQL,'#L23127-L23154'),
                   'counteroffer_feasibility':source_url(SQL,'#L19897-L19919'),
                   'primary_reason_priority':source_url(SQL,'#L26792-L26869')},
        'scope':'Full-request approval eligibility was computed with the fixed original application values under both strategies. Baseline counteroffer feasibility and amounts were separately checked for this selected transition.',
        'interpretation':'Single-parameter substitutions use the baseline policy, updating its threshold and the related review band together. Minimal sufficient sets answer a modeled what-if conditional on all other baseline settings. Primary reasons are ranked and can reflect counteroffer sizing.',
        'source_note':'The public lookup uses the refreshed May 28 baseline with the May 20 challenger. The retained parameter snapshot documents the registered policy settings.',
        'applications':seen,'full_approvals_reconstructed':full_approvals,'full_approval_discrepancies':len(approval_errors),
        'counteroffer_to_approve':sum(reason_counts.values()), 'baseline_dollars':offers[0], 'growth_dollars':offers[1],
        'dollar_increase':offers[1]-offers[0], 'policy':policy_receipt, 'baseline_reason_counts':reason_counts,
        'direct_baseline_blocks_by_reason':direct,'minimal_changes_for_approval_by_reason':sufficient,
        'minimal_changes_for_approval_all_1410':minimal_counts,
        'first_example_for_each_minimal_change_set_by_reason':expected_sets_by_reason,
        'original_counteroffer_sizing_limit_by_reason':binding,'examples':examples,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('cds_checkout', type=Path)
    parser.add_argument('--output', required=True, type=Path)
    args = parser.parse_args()
    out = args.output.resolve()
    require(not out.is_relative_to(args.cds_checkout.resolve()) and out != Path(__file__).resolve(),
            'Choose an output outside the source checkout and separate from this script')
    receipt = run(args.cds_checkout)
    out.write_text(json.dumps(receipt, default=str, indent=2, sort_keys=True) + '\n', encoding='utf-8')
    print(f"Verified {receipt['applications']:,} applications and {receipt['counteroffer_to_approve']:,} counteroffer-to-approval decisions.")


if __name__ == '__main__':
    main()
