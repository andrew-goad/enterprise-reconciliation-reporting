"""Build the CG02 opening case from the registered gate and retained PostgreSQL probes."""
import csv
import json
from decimal import Decimal

IDS = ('APP-00010877', 'APP-00007635')


def opening_case(kit):
    cases = json.loads((kit/'reproduction/cutoff_cases.json').read_text(encoding='utf-8'))
    pair = next(row for row in cases['comparisons'] if row['id'] == 'CG02')
    gate = next(g for g in pair['gates'] if g['parameter'] == 'decline_min_dti' and g['side'] == 'baseline')
    cases = [*gate['demonstrations'], gate['neighbors']['above']]
    observed = {Decimal(row['observed_value']) for row in cases if row['id'] in IDS}
    if len(observed) != 1 or gate['operator'] != '>=':
        raise ValueError('Opening applications must share the same debt-to-income ratio and inclusive decline rule.')
    dti = observed.pop()
    floor = Decimal(gate['cutoff'])
    above = dti + Decimal(gate['step'])
    with (kit/'reproduction/cutoff_validation/native_cases.csv').open(newline='') as stream:
        rows = {(r['application_id'], r['position']): r for r in csv.DictReader(stream)
                if r['group'] == pair['id'] and r['side_run'] == pair['baseline_run']
                and r['gate'] == gate['parameter'] and r['application_id'] in IDS}
    for app in IDS:
        for position, setting in [('original', floor), ('at', dti), ('above', above)]:
            row = rows[app, position]
            expected = 'MANUAL_REVIEW' if (app, position) == (IDS[0], 'above') else 'DECLINE'
            if Decimal(row['setting']) != setting or row['sql_outcome'] != expected:
                raise ValueError(f'Opening replay differs for {app} at {setting}.')
    if rows[IDS[1], 'above']['sql_path'] != 'HARD_POLICY_STOP':
        raise ValueError('The second applicant must retain an independent hard stop.')
    return {'floor': f'{floor:.2%}', 'dti': f'{dti:.2%}', 'above': f'{above:.2%}'}


def opening_text(case):
    return (f"Two applicants each owed {case['dti']} of monthly income in debt payments. "
            f"The recorded Baseline policy declined both. Its decline floor was {case['floor']}. "
            f"Moving that one floor to {case['dti']} still declined both because equality triggered the rule. "
            f"At {case['above']}, {IDS[0]} went to manual review. {IDS[1]} stayed declined because "
            "a higher-priority rule still blocked the application.")


def opening_url(app):
    return (f'#group=CG02&filter=borderline&side=baseline&rule=decline_min_dti&scope=inside&app={app}')


def opening_html(case):
    text = opening_text(case)
    for app in IDS:
        url = 'campaign.html' + opening_url(app).replace('&', '&amp;')
        text = text.replace(app, f'<a href="{url}">{app}</a>')
    return text
