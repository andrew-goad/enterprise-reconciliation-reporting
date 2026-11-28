"""Verify campaign synthesis, source-linked group findings, the downloaded data and responsive navigation."""
import argparse
import base64
from collections import Counter
import csv
from decimal import Decimal
import json
import struct
from pathlib import Path

from playwright.sync_api import sync_playwright

def require(ok, text):
    if not ok: raise ValueError(text)

def read(p):
    return json.loads(p.read_text(encoding='utf-8'))

def count_applications(patterns):
    """Count application memberships from the saved rule code for each matched ID."""
    counts = {}
    cap = ['product amount limit']
    for gid, group in patterns.items():
        per_rule = Counter(code for code, in struct.iter_unpack('<H', base64.b64decode(group['app_codes'], validate=True)))
        require(sum(per_rule.values()) == 50000, f'{gid} membership size')
        n = {'sufficient': 0, 'unique': 0, 'unique_exact_with_label_alternative': 0}
        for code, total in per_rule.items():
            rule = group['rules'][code]
            if rule['result'] != 'decision' or cap not in rule['minimal_setting_sets']:
                continue
            n['sufficient'] += total
            if len(rule['minimal_setting_sets']) == 1:
                n['unique'] += total
                if len(rule['decision_only_minimal_setting_sets']) > 1:
                    n['unique_exact_with_label_alternative'] += total
        counts[gid] = n
    return counts


def verify_opening(kit, text):
    with (kit/'reproduction/cutoff_validation/native_cases.csv').open(newline='') as f:
        rows = {(r['application_id'], r['position']):r for r in csv.DictReader(f)
                if (r['group'], r['gate'], r['side_run']) == ('CG02', 'decline_min_dti', 'M2-01')}
    first, second = 'APP-00010877', 'APP-00007635'
    for app in (first, second):
        for probe, expected in [('original','DECLINE'), ('at','DECLINE'),
                                ('above','MANUAL_REVIEW' if app == first else 'DECLINE')]:
            require(rows[app, probe]['sql_outcome'] == expected, f'{app}/{probe}: archived replay mismatch')
    require(rows[second, 'above']['sql_path'] == 'HARD_POLICY_STOP', 'Second applicant lost its higher-priority stop')
    def cutoff(probe):
        require(rows[first, probe]['setting'] == rows[second, probe]['setting'], 'Mismatched two-applicant probes')
        return format(Decimal(rows[first, probe]['setting']), '.2%')
    for sentence in (f"each owed {cutoff('at')} of monthly income", f"decline floor was {cutoff('original')}",
                     f"floor to {cutoff('at')} still declined both because equality", f"At {cutoff('above')}, {first} went to manual review",
                     f"{second} stayed declined because a higher-priority rule"):
        require(sentence in text, 'Visible opening differs from the PostgreSQL receipt: '+sentence)


def verify_attribution_copy(text, counts):
    total = sum(r['sufficient'] for r in counts.values())
    sole = sum(r['unique'] for r in counts.values())
    g = counts['CG14']
    for clause in (f'{total:,} of 104,492 changed decisions', f'{sole:,} cases it was the only minimal explanation',
                   f'other {total-sole:,}', f"{g['sufficient']:,} of its 8,221", f"only minimal explanation in {g['unique']:,}",
                   f"Another {g['unique_exact_with_label_alternative']:,}", 'CG04 application APP-00000677', '$665,360.71',
                   'requested-payment limits also sent it to the same review route'):
        require(clause in text, 'Visible product-cap explanation differs from application memberships: '+clause)


def follow_engine_quality_link(page, link):
    link.click()
    require(page.url.endswith('campaign-insights.html#engine-quality'), 'Wrong decision-engine audit route')
    require(page.locator('main section:target > h2').count() == 1, 'Decision-engine audit heading missing')
    page.wait_for_function("Math.abs(document.querySelector('main section:target').getBoundingClientRect().top) < innerHeight / 2")


def verify(kit,chrome):
    proof=read(kit/'reproduction/campaign_insights.json')
    original={x['id']:x for x in read(kit/'campaign.json')['groups']}
    patterns=read(kit/'reproduction/all_policy_drivers.json')['groups']
    case=read(kit/'reproduction/cg20_interaction_case.json')
    traces={frozenset(x['challenger_families']):x for x in case['substitutions']}
    eligibility='expanded counteroffer eligibility';cap='product amount limit';size='counteroffer sizing rules'
    require(case['application']=='APP-00000001' and case['original']['request']==37256.38,'Wrong high-balance case')
    require(traces[frozenset([eligibility])]['approved_cents']==2000000,'Eligibility-only amount')
    require(traces[frozenset([eligibility,cap])]['final_path'].endswith('REVIEW'),'Two-way route')
    require(traces[frozenset([eligibility,cap,size])]['approved_cents']==1750000,'Three-way amount')
    require(proof['unique_single_family']['product amount limit']==50023 and proof['unique_single_family']['modeled default-risk limits']==22564,'Unexpected campaign-wide unique drivers')
    counts = count_applications(patterns)
    require(proof['cap_by_pair'] == counts, 'Decision-group aggregation differs from individual memberships')
    require(counts['CG14'] == {'sufficient':7409,'unique':7406,'unique_exact_with_label_alternative':462},
            'Wrong revolving-credit attribution')
    cg04 = patterns['CG04']
    code, = struct.unpack_from('<H', base64.b64decode(cg04['app_codes']), 2 * (677 - 1))
    sets = cg04['rules'][code]['minimal_setting_sets']
    require(sorted(sets) == [[cap], ['requested payment limits']], 'CG04 alternatives do not support the narrative')
    reading_copy = (kit/'CAMPAIGN_FINDINGS.md').read_text(encoding='utf-8')
    verify_opening(kit, reading_copy)
    verify_attribution_copy(reading_copy, counts)
    same=proof['guardrail_pair_check']
    require(same['paired_application_ids']==50000 and same['per_id_checks']['different_starting_decisions']==1290
            and same['effect_vector_sha256']['CG16']==same['effect_vector_sha256']['CG17'],'Wrong two-portfolio effect check')
    r636=read(kit/'reproduction/residual_policy.json')
    trace=r636['traces'][dict(r636['groups']['CG02']['records'])[636]]
    require(trace['sufficient_family_masks']==[1<<r636['policy_family_bits'].index('modeled default-risk limits')],'Unexpected residual explanation')
    with (kit/'Campaign_Insights.csv').open(encoding='utf-8-sig',newline='') as f:rows=list(csv.DictReader(f))
    require(len(rows)==len(original)==20,'Missing scorecard rows')
    for row in rows:
        gid=row['pair'];g=original[gid]
        for k in ('gained','lost','matched','net','decision_changed','any_output_changed'):
            require(int(row[k])==g[k],f'{gid} count {k}')
        for k in ('baseline_offers','challenger_offers','baseline_amount','challenger_amount','delta_amount','delta_expected_loss'):
            require(Decimal(row[k])==Decimal(g[k]),f'{gid} value {k}')
        require(Decimal(row['principal_new'])-Decimal(row['principal_lost'])+Decimal(row['principal_change_retained'])==Decimal(row['delta_amount']),f'{gid} missing principal change')
        c=Counter()
        for b,after in patterns[gid]['cells'].items():
            for a,entry in after.items():
                if b!=a:c.update({p['label']:p['count'] for p in entry['patterns']})
        require(max(c.values())==c[row['leading_decision_mechanism']]==int(row['leading_mechanism_count']),f'{gid} narrative doesnt apply to changed decisions')
    require(proof['mechanism_target']['different_explanations']==16166 and proof['partitions']['same_decision_and_amount_other_fields_changed']==50530,'Unexpected audit coverage')
    widths=[]
    with sync_playwright() as pw:
        browser=pw.chromium.launch(executable_path=str(chrome) if chrome else None,args=['--no-sandbox'])
        for width in (320,390,1440):
            ctx=browser.new_context(viewport={'width':width,'height':850},accept_downloads=True,offline=True)
            page=ctx.new_page(); errors=[];page.on('pageerror',lambda e: errors.append(str(e)))
            page.goto((kit/'campaign-insights.html').resolve().as_uri())
            require(page.title().startswith('Campaign insights') and page.locator('.family').count()==7,'Campaign site heading or sections')
            verify_opening(kit, page.locator('#opening-probes').inner_text())
            verify_attribution_copy(page.locator('#limits').inner_text().replace('\n',' '), counts)
            require('3,853 Baseline counteroffers cited elevated risk' in page.locator('#family-2').text_content() and
                    '779 of those 989' in page.locator('#family-2').text_content(), 'Growth caption denominator')
            require(page.evaluate('document.documentElement.scrollWidth<=innerWidth'),'Campaign page exceeds viewport')
            page.locator('header summary').click()
            follow_engine_quality_link(page, page.locator('header nav a[href="#engine-quality"]'))
            amounts = page.locator('#engine-quality .quality-amounts')
            require(amounts.locator('dt').count() == amounts.locator('dd').count() == 3, 'Missing worked amounts')
            require(amounts.evaluate('el => el.scrollWidth <= el.clientWidth'), 'Worked amounts exceed their container')
            evidence = page.locator('#engine-quality details')
            evidence.locator('summary').click()
            require(evidence.locator('a[href="VALIDATION.md"]').is_visible(), 'Audit evidence did not open')
            for node in page.locator('.family').all():
                if not node.evaluate('el=>el.open'):node.locator('summary').click()
                require(node.locator('table').is_visible(),'Family details did not expand')
            require(page.locator('.family tbody tr').count()==20,'Missing comparison link')
            # Each download supports a different reading level. Inspect its exact filename and bytes.
            for filename in ('Campaign_Insights.csv', 'Borderline_Narrative_Scorecard.csv'):
                link = page.locator(f'a[download][href="{filename}"]')
                require(link.count() == 1, f'Missing or ambiguous {filename} download')
                with page.expect_download() as event:
                    link.click()
                downloaded = event.value
                require(downloaded.suggested_filename == filename, f'Wrong download name for {filename}')
                require(downloaded.path().read_bytes() == (kit/filename).read_bytes(), f'Downloaded file differs: {filename}')
            case_link=page.get_by_role('link',name='Follow a high-balance application');case_link.click()
            require('CG20' in page.url and 'APP-00000001' in page.url,'Wrong linked application')
            for file in ('index.html', 'campaign.html'):
                page.goto((kit/file).resolve().as_uri())
                verify_opening(kit, page.locator('#opening-probes').inner_text())
                require(page.locator('#opening-probes a').count() == 2, 'Expected two cutoff applicant links')
                if file == 'index.html':
                    audit_link = page.locator('#showcase a[href="campaign-insights.html#engine-quality"]')
                else:
                    page.locator('#menu summary').click()
                    audit_link = page.locator('#menu a[href="campaign-insights.html#engine-quality"]')
                follow_engine_quality_link(page, audit_link)
            require(not errors,'Browser errors')
            widths.append(width);ctx.close()
        browser.close()
    return {'cap_counts': {'campaign_sufficient':sum(x['sufficient'] for x in counts.values()),'campaign_unique':sum(x['unique'] for x in counts.values()),'CG14':counts['CG14']},
            'first_case_native_rows_checked':6,'CG04_two_independent_singletons':sets,'portfolios':20,'policy_families':7,'exact_portfolio_principal_bridges':20,'reader_widths':widths,'engine_quality_entry_points_per_width':['showcase link','explorer Contents','Findings Contents'],'download_hash_at_every_width':'verified', 'verified_downloads':['Campaign_Insights.csv','Borderline_Narrative_Scorecard.csv'],'high_balance_setting_combinations':len(traces),'high_balance_path_changes_checked':3,'residual_case':'CG02 / APP-00000636'}
if __name__=='__main__':
    ap=argparse.ArgumentParser(description=__doc__);ap.add_argument('kit',type=Path);ap.add_argument('--chromium',type=Path);ap.add_argument('--output',type=Path,required=True);args=ap.parse_args()
    receipt=verify(args.kit,args.chromium);args.output.write_text(json.dumps(receipt,indent=2)+'\n');print(receipt)
