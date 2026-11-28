"""Independently reconcile the extracted filter data and selected case evidence offline."""
import argparse
import base64
import json
from decimal import Decimal
from pathlib import Path

from cutoff_validation.check_browser_membership import check as compare_identifiers


def require(condition, message):
    if not condition:
        raise ValueError(message)


def read(path):
    return json.loads(path.read_text(encoding='utf-8'))


def check_membership(source, total):
    masks = {}
    by_gate = {}
    for run, record in source['runs'].items():
        union = 0
        gates = {row['parameter']: row for row in record['gates']}
        require(len(record['gates']) == len(gates) and set(gates) == set(source['parameters']), f'{run}: incomplete or duplicate gates')
        for parameter, gate in gates.items():
            raw = base64.b64decode(gate['bits'], validate=True)
            mask = int.from_bytes(raw, byteorder='little')
            require(len(raw) == (total + 7) // 8 and mask.bit_length() <= total, f'{run} {parameter}: invalid application IDs')
            require(mask.bit_count() == gate['count'], f'{run} {parameter}: incorrect gate count')
            by_gate[run, parameter] = mask
            union |= mask
        require(union.bit_count() == record['any_count'], f'{run}: incorrect union of gates')
        masks[run] = union
    appearances = 0
    for pair, row in source['comparisons'].items():
        left, right = (masks[row[f'{side}_run']] for side in ('baseline', 'challenger'))
        expected = (left.bit_count(), right.bit_count(), (left & right).bit_count(), (left | right).bit_count())
        actual = tuple(row[key] for key in ('baseline_count','challenger_count','both_count','either_count'))
        require(expected == actual, f'{pair}: incorrect counts by policy side or overlap')
        appearances += actual[-1]
    return by_gate, appearances


def verify(folder):
    source = read(folder/'borderline_membership.json')
    study = read(folder/'cutoff_cases.json')
    total = source['application_count']
    require(total == 50_000 and len(source['runs']) == 31 and len(source['comparisons']) == 20, 'Unexpected campaign scope')
    bands, appearances = check_membership(source, total)
    cleared = source['cleared_approval']
    require(cleared['runs'].keys() == source['runs'].keys() and cleared['comparisons'].keys() == source['comparisons'].keys(), 'Different study populations')
    require(Decimal(cleared['margin_ratio']) == Decimal('0.0001'), 'Unexpected approval-edge margin')
    cleared_masks, cleared_appearances = check_membership(cleared, total)
    oracle = read(folder / 'cutoff_validation/original-source-membership.json')
    identifier_check = compare_identifiers(source, oracle)
    cases_by_id = {record['id']: record for record in study['comparisons']}
    require(len(study['comparisons']) == len(cases_by_id) and cases_by_id.keys() == source['comparisons'].keys(), 'Inconsistent comparison registry')
    neighbors_checked = 0
    gate_count = 0
    for pair, comparison in cases_by_id.items():
        gates = set()
        for gate in comparison['gates']:
            side, run, parameter = gate['side'], gate['run'], gate['parameter']
            require((side, parameter) not in gates, f'{pair}: duplicated threshold test')
            gates.add((side, parameter)); gate_count += 1
            require(source['comparisons'][pair][f'{side}_run'] == run == comparison[f'{side}_run'], f'{pair}: different run')
            row = next(row for row in source['runs'][run]['gates'] if row['parameter'] == parameter)
            cutoff = Decimal(gate['cutoff'])
            radius = max(cutoff * Decimal(source['runs'][run]['buffer_ratio']), Decimal('0.000001'))
            require(Decimal(row['cutoff']) == cutoff and Decimal(row['band_radius']) == radius, f'{pair} {parameter}: incorrect cutoff band')
            require(sum(gate[key] for key in ('lower_count','equal_count','upper_count')) == total, f'{pair}: incomplete search population')
            for position, key in [('below','lower_count'),('at','equal_count'),('above','upper_count')]:
                case = gate['neighbors'][position]
                require((case is None) == (gate[key] == 0), f'{pair}: incorrect missing neighbor')
                if case is None:
                    continue
                distance = Decimal(case['observed_value']) - cutoff
                require(distance == Decimal(case['signed_distance']), f'{pair}: incorrect case distance')
                require((distance < 0 if position == 'below' else distance > 0 if position == 'above' else distance == 0), f'{pair}: neighbor on wrong side')
                ident = int(case['id'].removeprefix('APP-'))
                require(1 <= ident <= total, f'{pair}: invalid representative ID')
                actual = bool(bands[run, parameter] & (1 << (ident-1)))
                require(actual == (abs(distance) <= radius), f'{pair}: case disagrees with its original policy band')
                neighbors_checked += 1
        require(gates == {(side, gate) for side in ('baseline','challenger') for gate in source['parameters']}, f'{pair}: incomplete policy coverage')
    edge = study['approval_edge']
    bit = 1 << (int(edge['id'].removeprefix('APP-')) - 1)
    gate = edge['run'], edge['parameter']
    require(not (bit & bands[gate]) and bit & cleared_masks[gate], 'Approval-edge example classified under wrong original band')
    require(edge['original']['decision'] == edge['last_unchanged']['decision'] == 'APPROVE' and edge['first_change']['decision'] == 'MANUAL_REVIEW', 'Incorrect approval crossover')
    return {'scope': 'Offline cross-check of packaged selections, counts and displayed neighbor distances', 'comparisons': len(cases_by_id), 'policy_runs': len(source['runs']), 'gates': gate_count, 'neighbors_checked': neighbors_checked, 'in_band_comparison_appearances': appearances, 'just_cleared_comparison_appearances': cleared_appearances, 'approval_edge_id': edge['id'], 'independent_identifier_checks': identifier_check, 'pass': True}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--data', type=Path, default=Path(__file__).resolve().parent, help='Directory containing the two extracted JSON evidence files')
    print(json.dumps(verify(parser.parse_args().data), indent=2))
