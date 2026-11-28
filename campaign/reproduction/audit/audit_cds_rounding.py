"""Recount CG06 and test finer counteroffer rounding on its archived failures.

From the repository root, with Python 3.10+ and the pinned upstream CDS checkout:
    python campaign/reproduction/audit/audit_cds_rounding.py PATH_TO_CDS --verify

Omit --verify to print a fresh receipt as JSON. The program reads the original
CDS inputs, policy snapshot, SQL identity and 500 archived outcome shards. It
leaves both checkouts intact. Only the increments in the hypothetical amount
tests vary. The archived credit decisions remain the historical observations.
"""
import argparse
from collections import Counter
import csv
from decimal import Decimal
import hashlib
import io
import json
from pathlib import Path

from check_cg06_rule import (
    DIGESTS, PIN, RAW, archived_pairs, checked_source, expected_scope, policy, require,
)

HERE = Path(__file__).resolve().parent
CAMPAIGN = HERE.parents[1]
OFFERS = {'APPROVE', 'COUNTEROFFER'}
VARIANTS = ('original', '100', '1')


def money(value):
    return format(Decimal(value).quantize(Decimal('.01')), 'f')


def feasible(amount, row, product):
    req = Decimal(row['requested_amount'])
    return (
        product['counteroffer_allowed_flag']
        and 0 < amount < req
        and product['product_min_approved_amount'] <= amount <= product['product_max_approved_amount']
        and amount >= req * product['product_min_counteroffer_pct']
        and amount >= req * (1 - product['product_max_exposure_reduction_pct'])
        and Decimal(row['payment_to_income_ratio']) * amount / req <= product['counteroffer_target_pti']
        and amount * Decimal(row['estimated_pd']) * Decimal(row['estimated_lgd']) <= product['product_approved_el_cap']
    )


def summarize(records, equal_request):
    keys = [r['application_id'] for r in records]
    return {
        'feasible_applications':len(keys),
        'hypothetical_principal':money(sum(r['amount'] for r in records)),
        'modeled_expected_loss':money(sum(r['expected_loss'] for r in records)),
        'by_product':dict(sorted(Counter(r['product'] for r in records).items())),
        'request_equals_product_minimum_overlap':len(set(keys) & equal_request),
        'sha256_ordered_feasible_ids':hashlib.sha256(''.join(k+'\n' for k in keys).encode('ascii')).hexdigest(),
    }


def study(cds):
    strategy, products = policy(cds)
    original = csv.DictReader(io.StringIO(checked_source(cds, RAW)))
    traces = json.loads((CAMPAIGN/'cg06_application_traces.json').read_text(encoding='utf-8'))
    seen = set()
    equal_request = set()
    results = {k:[] for k in VARIANTS}
    observed, mechanism, binding = Counter(), Counter(), Counter()
    example = None
    for row, (seq, before, after) in zip(original, archived_pairs(cds), strict=True):
        app = row['application_id']
        require(app == f'APP-{seq:08d}' and app not in seen, 'Application pair identity mismatch')
        seen.add(app)
        product = products[row['product_type']]
        model = expected_scope(row, strategy, product)
        pair = (before['outcome'], after['outcome'])
        observed['baseline_manual_reviews'] += pair[0] == 'MANUAL_REVIEW'
        observed['challenger_manual_reviews'] += pair[1] == 'MANUAL_REVIEW'
        observed['baseline_offers'] += pair[0] in OFFERS
        observed['challenger_offers'] += pair[1] in OFFERS
        observed['standard_feasible_counteroffers'] += model['route'] == 'feasible_counteroffer'
        if not model['target']:
            require(app not in traces and before == after, f'{app}: out-of-scope row differs')
            continue
        require(pair == ('MANUAL_REVIEW','DECLINE') and app in traces, f'{app}: archived route differs')
        observed['failed_counteroffers'] += 1
        for field in ('unrounded_ceiling', 'rounded_ceiling', 'minimum_viable', 'increment', 'request', 'binding_limit', 'failed_tests'):
            require(model[field] == traces[app][field], f'{app}: trace differs at {field}')
        ceiling = Decimal(model['unrounded_ceiling'])
        minimum = Decimal(model['minimum_viable'])
        standard = Decimal(model['rounded_ceiling'])
        if ceiling < minimum:
            mechanism['ceiling_below_minimum_before_rounding'] += 1
        elif standard < minimum:
            mechanism['rounding_below_otherwise_viable_minimum'] += 1
            binding.update(model['binding_limit'])
        else:
            require(standard == Decimal(row['requested_amount']) == product['product_min_approved_amount']
                    and model['failed_tests'] == ['below requested amount'], f'{app}: unclassified failure')
            equal_request.add(app)
        tested = {}
        for label in VARIANTS:
            step = Decimal(model['increment'] if label == 'original' else label)
            amount = (ceiling // step) * step
            passed = feasible(amount, row, product)
            tested[label] = {'amount':money(amount), 'passes_amount_constraints':passed}
            if passed:
                results[label].append({'application_id':app, 'product':row['product_type'], 'amount':amount,
                                       'expected_loss':amount * Decimal(row['estimated_pd']) * Decimal(row['estimated_lgd'])})
        if app == 'APP-00001308':
            example = {'application_id':app, 'product':row['product_type'], 'recorded_baseline':pair[0],
                       'recorded_challenger':pair[1], 'request':model['request'], 'minimum_viable':str(minimum),
                       'raw_ceiling':str(ceiling), 'binding_limit':model['binding_limit'],
                       'original_increment':model['increment'], 'amount_tests':tested}
    observed['applications'] = len(seen)
    observed['outside_fallback_scope'] = len(seen) - observed['failed_counteroffers']
    mechanism['request_equals_product_minimum'] = len(equal_request)
    mechanism['rounding_gap_by_binding_constraint'] = dict(sorted(binding.items()))
    require(len(seen) == 50000 and observed['failed_counteroffers'] == len(traces) and set(traces)<=seen,
            'Historical target membership differs')
    require(example is not None and not results['original'], 'Original-increment control differs')
    return {'cds_commit':PIN, 'source_sha256':DIGESTS, 'comparison':'CG06', 'observed':dict(observed),
            'mechanism':dict(mechanism), 'sensitivity':{k:summarize(v,equal_request) for k,v in results.items()},
            'worked_application':example,
            'scope':'Conditional amount feasibility among the archived failed counteroffers. Each candidate must pass the original product, payment, exposure reduction and modeled loss tests. Aggregate modeled loss uses offered principal × simulated PD × LGD, summed before rounding to cents. Acceptance, funding and repayment were unobserved.'}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('cds', type=Path)
    parser.add_argument('--verify', action='store_true', help='Compare the fresh receipt with the distributed reference')
    arguments = parser.parse_args()
    receipt = study(arguments.cds)
    if arguments.verify:
        expected = json.loads((HERE/'cds_rounding_quality.json').read_text(encoding='utf-8'))
        require(receipt == expected, 'Recomputed sensitivity differs from cds_rounding_quality.json')
        print('Verified CG06 archived decisions, source fields, rounding sensitivities and worked application.')
    else:
        print(json.dumps(receipt, indent=2))
