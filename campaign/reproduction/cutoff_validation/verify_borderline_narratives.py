"""Audit installed scorecard and the actual offline visitor text.

From campaign, run python reproduction/cutoff_validation/verify_borderline_narratives.py
with --chromium PATH if needed. Requires Python 3.10+, Playwright and Chromium.
"""
import argparse
import csv
import hashlib
import json
import re
from pathlib import Path
from urllib.parse import urlencode
from playwright.sync_api import sync_playwright

from check_narrative_scorecard import validate_scorecard
from verify_cutoff_membership import SCORECARD_COLUMNS

CATS=('APPROVE','COUNTEROFFER','MANUAL_REVIEW','DECLINE')
def must(value,message):
    if not value: raise ValueError(message)
def load(path):
    return json.loads(path.read_bytes())
def integer(dic,name):
    return int(dic[name])

def verify_data(root):
    proof=load(root/'reproduction/cutoff_validation/original-source-membership.json')
    scorecard = root/'Borderline_Narrative_Scorecard.csv'
    source_check = validate_scorecard(scorecard, proof, load(root/'campaign.json'))
    groups=load(root/'decision_groups.json')
    ledger=load(root/'reproduction/all_policy_drivers.json')
    identity=load(root/'reproduction/cutoff_validation/membership-identity.json')
    rows=list(csv.DictReader((root/'Borderline_Narrative_Scorecard.csv').open(encoding='utf8',newline='')))
    ensure_keys = SCORECARD_COLUMNS
    must(set(ensure_keys)<=rows[0].keys() and 'affected' not in rows[0],'Public columns')
    keyed={(r['level'],r['comparison'],r['baseline'],r['challenger']):r for r in rows}
    must(len(rows)==len(keyed)==341,'Expected a full campaign scorecard')
    for group,cell in groups.items():
        portfolio=keyed['portfolio',group,'','']; total=[0]*len(ensure_keys)
        for a in CATS:
            for b in CATS:
                r=keyed['decision group',group,a,b]; get=lambda k:integer(r,k)
                size=cell[a][b]['count']; hits=proof['borderline_by_decision_transition'][group][a+' -> '+b]
                must(get('matched_application_comparisons')==size and get('in_tracked_band')==hits,group+' exact original transitions')
                must(get('in_band_decision_changed')==(hits if a!=b else 0) and get('decision_changed')==(size if a!=b else 0),group+' changes')
                must(get('in_band_decision_changed')+get('in_band_decision_held')==hits,group+' conserved decisions')
                must(sum(get(k) for k in ['in_band_baseline_only','in_band_challenger_only','in_band_both_policies'])==hits,group+' conserved policy sides')
                must(get('in_band_decision_changed')<=get('in_band_any_compared_output_changed')<=min(hits,cell[a][b]['any_output_changed']),group+' measured output bounds')
                must(get('just_cleared_also_in_tracked_band')<=min(get('just_cleared_approval'),hits),group+' cleared overlap')
                if a!='APPROVE' and b!='APPROVE':must(get('just_cleared_approval')==0,group+' no approval')
                for i,k in enumerate(ensure_keys):total[i]+=get(k)
        must(total==[integer(portfolio,k) for k in ensure_keys],group+' portfolio')
        must(integer(portfolio,'in_tracked_band')==proof['union_by_pair'][group]['either_count'],group+' original membership')
    allrow=keyed['campaign','all 20 comparisons','','']; allpairs=[r for r in rows if r['level']=='portfolio']
    must(all(sum(integer(r,k) for r in allpairs)==integer(allrow,k) for k in ensure_keys),'campaign totals')
    must(integer(allrow,'in_tracked_band')==identity['policy_band']['sum_within_pair_distinct_applications'] and integer(allrow,'just_cleared_approval')==identity['just_cleared']['sum_within_pair_distinct_applications'],'Independent membership identity')
    for gid in ['CG01','CG10','CG12']:
        pat=ledger['groups'][gid]['cells']['MANUAL_REVIEW']['DECLINE']
        must(all('Modeled default-risk limits alone' in z['label'] for z in pat['patterns']),gid+' screening attribution')
    for gid in ['CG03','CG07','CG08']:
        pat=ledger['groups'][gid]['cells']['APPROVE']['MANUAL_REVIEW']
        must(all(any(phrase in z['label'].lower() for phrase in ['debt-to-income','requested payment limits']) for z in pat['patterns']),gid+' affordability attribution')
    must(sum(x['count'] for key in ('MANUAL_REVIEW','DECLINE') for dest,x in groups['CG20'][key].items() if dest in ('APPROVE','COUNTEROFFER'))==groups['CG20']['MANUAL_REVIEW']['COUNTEROFFER']['count'],'CG20 newly offered headline')
    return {'numeric_values_checked':source_check['numeric_values_checked'],'checked_portfolios':len(groups),'checked_decision_cells':16*len(groups),'scorecard_rows':len(rows),
            'direct_source_comparisons':sum(integer(r,'matched_application_comparisons') for r in allpairs),
            'original_source_gate_counts_sha256':hashlib.sha256((root/'reproduction/cutoff_validation/original-source-membership.json').read_bytes()).hexdigest(),
            'actual_decision_reason_control_groups':['CG01','CG03','CG07','CG08','CG10','CG12','CG20'],
            'totals':{k:integer(allrow,k) for k in ensure_keys}}

def verify_browser(root, executable):
    applications=[]; errors=[]
    rendered_side_splits = 0
    with sync_playwright() as pw:
        with pw.chromium.launch(executable_path=executable,args=['--no-sandbox']) as browser:
            p=browser.new_page(viewport={'width':390,'height':844})
            p.on('pageerror',lambda err:errors.append(str(err)))
            url=(root/'campaign.html').as_uri()
            def visit(group,app,opts=None):
                p.goto('about:blank')
                state={'group':group,'app':app,**(opts or {})}
                p.goto(url+'#'+urlencode(state))
                p.wait_for_function('id=>document.querySelector("#rec-id")?.textContent===id',arg=app)
                p.wait_for_function('()=>window.BorderlineNarratives && document.querySelector("#border-portfolio-note")?.textContent.length>0')
            visit('CG02','APP-00029058')
            must('lower review edge' in p.locator('#border-ordinary').inner_text(),'Ordinary approved record must show edge evidence')
            p.locator('#border-ordinary a').click()
            p.wait_for_function('()=>!document.querySelector("#border-record").hidden')
            must('0.0005 percentage points' in p.locator('#border-test').inner_text(),'Cleared candidate controlled approval')
            applications.append('CG02 29058 ordinary record and controlled edge')
            facts=p.evaluate("""()=>{const res={};for(const [pair,v] of Object.entries(CDSBorderlineNarrativeCounts.pairs)){
              const host=document.createElement('div');BorderlineNarratives.portfolio(pair,host);
              const row={portfolio:host.textContent,cells:{}};
              for(const k of Object.keys(v.cells)){const [a,b]=k.split('|');BorderlineNarratives.cell(pair,a,b,host);row.cells[k]=host.textContent}res[pair]=row;
            }return res}""")
            score=list(csv.DictReader((root/'Borderline_Narrative_Scorecard.csv').open()))
            for r in score:
                if r['level']=='campaign':continue
                n=int(r['matched_application_comparisons']);h=int(r['in_tracked_band']);row=facts[r['comparison']]
                txt=row['portfolio'] if r['level']=='portfolio' else row['cells'][r['baseline']+'|'+r['challenger']]
                must((f'{h:,} of {n:,}' in txt) if n else ('No archived application' in txt),str(r))
                must(not re.search(r'affected|caused by proximity|proved by proximity',txt,re.I),'Unjustified causal language')
                if r['level'] == 'decision group' and h:
                    baseline = int(r['in_band_baseline_only'])
                    challenger = int(r['in_band_challenger_only'])
                    both = int(r['in_band_both_policies'])
                    split = (f'The baseline alone flagged {baseline:,} for proximity, '
                             f'the challenger alone flagged {challenger:,}, and both policies flagged {both:,}.')
                    must(split in txt, f"Rendered side split {r['comparison']} {r['baseline']} -> {r['challenger']} expected: {split}")
                    rendered_side_splits += 1
            for app,gate,word in [('APP-00036598','approve_max_estimated_pd_proxy','full request'),('APP-00037795','approve_max_estimated_pd_proxy','one-rule test'),('APP-00010877','decline_min_dti','60.02%'),('APP-00007635','decline_min_dti','hard-stop')]:
                visit('CG02',app,{'filter':'borderline','side':'baseline','rule':gate})
                must(word.lower() in p.locator('#border-test').inner_text().lower(),app+' controlled test')
                must(('below' in p.locator('#border-distances').inner_text().lower() or 'above' in p.locator('#border-distances').inner_text().lower()),app+' observed margin')
                applications.append('CG02 '+app)
            visit('CG01','APP-00036598',{'filter':'borderline','side':'baseline','rule':'approve_max_estimated_pd_proxy'})
            must('growth' not in p.locator('#border-test').inner_text().lower(),'CG02 growth explanation leaked into CG01')
            applications.append('CG01 36598 comparison isolation')
            visit('CG02','APP-00000001',{'filter':'borderline'})
            t=p.locator('#border-distances').inner_text().lower()
            must('outside this filter' in p.locator('#border-record-summary').inner_text() and 'inside its review band' not in t,'False membership on outside applicant')
            applications.append('CG02 1 outside all tracked bands')
            visit('CG02','APP-00007635',{'filter':'borderline','scope':'cleared','side':'baseline','rule':'approve_max_estimated_pd_proxy'})
            t=p.locator('#border-distances').inner_text().lower()
            must('outside this filter' in p.locator('#border-record-summary').inner_text() and 'this approved input sits' not in t and 'decline' in t,'False approval on outside applicant')
            applications.append('CG02 7635 excluded from approval-edge filter')
            p.goto((root/'campaign-insights.html').as_uri()+'#borderline-insights')
            z=p.locator('#borderline-insights')
            must('27,157' in z.inner_text() and '210,162' in z.inner_text() and '30 comparisons' in z.inner_text(),'Campaign narrative counts')
            for a in z.locator('a').all():
                href=a.get_attribute('href')
                if 'APP-' in href: must('filter=borderline' in href,'Insight links should open the cutoff experiment')
            must(not errors,str(errors))
            version=browser.version
    return {'rendered_in_band_side_splits':rendered_side_splits,'viewport':[390,844],'browser':version,'local_file_offline':True,
            'rendered_portfolios':len(facts),'rendered_decision_cells':sum(len(v['cells']) for v in facts.values()),'application_paths':applications,'page_errors':errors}

if __name__=='__main__':
    ap=argparse.ArgumentParser(description=__doc__);ap.add_argument('--campaign',type=Path,default=Path(__file__).resolve().parents[2]);ap.add_argument('--chromium');ap.add_argument('--output',type=Path,required=True)
    opts=ap.parse_args(); root=opts.campaign.resolve()
    record={'pass':True,'numbers':verify_data(root),'visitor_walkthrough':verify_browser(root,opts.chromium)}
    opts.output.write_text(json.dumps(record,indent=2)+'\n',encoding='utf8');print(json.dumps(record))
