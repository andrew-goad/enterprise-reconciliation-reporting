"""Build the campaign synthesis from matched portfolios, decision narratives and application rule tests.

python reproduction/build_campaign_insights.py --cds ../cds-source --kit .
"""
import argparse
from collections import Counter
import csv
from decimal import Decimal
from html import escape
import io
import json
from pathlib import Path

from audit.check_cg06_rule import SNAP, PIN, checked_source, require
from audit.summarize_campaign_settings import go as summarize_settings

FAMILIES = [
    ('Counteroffer expansion',('CG18','CG19','CG20')),
    ('Growth',('CG02','CG09')),
    ('Tighter risk',('CG01','CG10','CG12')),
    ('Tighter affordability',('CG03','CG07','CG08')),
    ('Selective counteroffers',('CG04','CG11','CG15')),
    ('Product guardrails',('CG05','CG13','CG14','CG16','CG17')),
    ('Review reduction',('CG06',)),
]
SCENARIOS = {
    'M1-01':'Reference portfolio','M1-02':'Rates up 2 points','M1-03':'Rates down 2 points',
    'M1-04':'Rates up 3 points','M1-07':'Near-prime mix','M1-08':'Credit stress',
    'M1-10':'Unsecured growth','M1-12':'Revolving-credit expansion','M1-14':'High balances',
    'M1-18':'Unsecured loss-severity stress','M1-19':'Broad loss-severity stress',
}
RUN_IDENTITY = {'module2_run_id','strategy_run_id','strategy_run_ts','run_sequence_number',
                'source_module1_scenario_name','source_module1_scenario_set_name'}


def read(path):
    return json.loads(path.read_text(encoding='utf-8'))


def millions(value):
    n=Decimal(value)
    return ('−' if n<0 else '+')+f'${abs(n)/1000000:,.2f}m' if n else '$0'


def count(value):
    return f'+{value:,}' if value>0 else (f'−{abs(value):,}' if value<0 else '0')


def app_url(gid,app):
    return f'campaign.html#group={gid}&amp;app={app}'


def dataset(kit,cds):
    groups={g['id']:g for g in read(kit/'campaign.json')['groups']}
    audits=read(kit/'audit_stories.json'); drivers=read(kit/'reproduction/all_policy_drivers.json')
    shape=summarize_settings(kit/'reproduction/all_policy_drivers.json')
    partitions=read(kit/'reproduction/residual_policy.json')['cohort_partitions']
    cards={r['module2_run_id']:r for r in csv.DictReader(io.StringIO(checked_source(cds,SNAP)))}
    def settings(run):
        card=cards[run]
        shared={k:v for k,v in json.loads(card['strategy_params_jsonb']).items() if k not in RUN_IDENTITY}
        products=sorted(json.loads(card['product_policy_params_jsonb']),key=lambda p:p['product_type'])
        return shared,products
    rows=[]; family_list=[]
    for family,ids in FAMILIES:
        for role in ('baseline_run','challenger_run'):
            ref=settings(groups[ids[0]][role])
            require(all(settings(groups[gid][role])==ref for gid in ids),f'Policy cards differ within {family}, {role}')
        family_list.append({'family':family,'pairs':list(ids),'identical_registered_business_settings_within_family':True})
        for gid in ids:
            g=groups[gid]; bridge=audits[gid]['principal_bridge']; proof=drivers['groups'][gid]
            require(bridge['gained_cents']-bridge['lost_cents']+bridge['retained_delta_cents']==bridge['net_cents']==int(Decimal(g['delta_amount'])*100),'Dollar bridge mismatch')
            require(g['challenger_offers']-g['baseline_offers']==g['gained']-g['lost']==g['net'],'Net offer mismatch')
            require(g['matched']==50000 and proof['portfolio']['count']==g['matched'],'Source denominator mismatch')
            mechanisms={r['label']:r for r in proof['rules']}
            changed=Counter(); examples={}
            for base,cs in proof['cells'].items():
                for comp,c in cs.items():
                    if base==comp:continue
                    for line in c['patterns']:
                        require(mechanisms[line['label']]['result']=='decision','Unrelated mechanism counted as changed decision')
                        name=line['label'];changed[name]+=line['count'];examples.setdefault(name,line['example'])
            require(sum(changed.values())==g['decision_changed'],'Changed-decision mechanisms do not reconcile')
            top,n=changed.most_common(1)[0]
            rows.append({'family':family,'pair':gid,'scenario':SCENARIOS[g['source_run']],'source_run':g['source_run'],
                         'baseline_run':g['baseline_run'],'challenger_run':g['challenger_run'],'matched':g['matched'],
                         **{name:g[name] for name in ('baseline_offers','challenger_offers','gained','lost','net','baseline_amount','challenger_amount','delta_amount','baseline_expected_loss','challenger_expected_loss','delta_expected_loss','decision_changed','any_output_changed')},
                         'principal_new':str(Decimal(bridge['gained_cents'])/100),'principal_lost':str(Decimal(bridge['lost_cents'])/100),
                         'principal_change_retained':str(Decimal(bridge['retained_delta_cents'])/100),
                         'leading_decision_mechanism':top,'leading_mechanism_count':n,'leading_mechanism_example':examples[top],
                         'portfolio_narrative':proof['portfolio']['headline']})
    require(len(rows)==len({r['pair'] for r in rows})==len(groups)==20,'Incomplete campaign')
    require(sum(partitions.values())==sum(r['matched'] for r in rows)==1000000,'Campaign denominator mismatch')
    return {'source_revision':PIN,'unit':'One synthetic application in one registered policy comparison. Reused source runs and IDs recur across comparisons.',
            'families':family_list,'rows':rows,'partitions':partitions,
            'mechanism_target':{'different_explanations':shape['scope_depends_on_target'],'changed_decisions':sum(r['decision_changed'] for r in rows),
             'decision_only':shape['decision_label_only_shape'],'decision_route_amount':shape['by_mutually_exclusive_output']['decision']},
            'unique_single_family':{k:v for k,v in shape['exact_decision_route_and_amount_by_family']['decision'].items() if ' + ' not in k and ' OR ' not in k},
            'full_policy_combinations':sum(g['tested_family_combinations'] for g in drivers['groups'].values()),
            'source_runs':len({r['source_run'] for r in rows}),
            'guardrail_pair_check':read(kit/'reproduction/audit/guardrail_id_comparison.json'),
            'examples':{'expansion':{'group':'CG20','application':'APP-00000001',
                'pattern_count':next(x['count'] for x in drivers['groups']['CG20']['cells']['MANUAL_REVIEW']['COUNTEROFFER']['patterns'] if x['example']=='APP-00000001')},
                'growth':{'group':'CG02','application':'APP-00000011'},'reasons':{'group':'CG02','application':'APP-00000636'},'queue':{'group':'CG06','application':'APP-00000039'}}}


def report(data,kit):
    rows=data['rows']; byid={r['pair']:r for r in rows}
    expansion=[byid[k] for k in ('CG18','CG19','CG20')]
    a,b,c=expansion
    shape=data['mechanism_target']; parts=data['partitions']; different=shape['different_explanations']
    percent=100*different/shape['changed_decisions'];hidden=parts['same_decision_amount_changed']+parts['same_decision_and_amount_other_fields_changed']
    lead='Expanding counteroffers gave more applicants an offer in all three simulations. Only the high-balance portfolio grew in total dollars offered.'
    flip=f"The same counteroffer rules added {a['net']:,} offers on the reference portfolio and {b['net']:,} on the near-prime portfolio. Total proposed lending fell by {millions(a['delta_amount'])[1:]} and {millions(b['delta_amount'])[1:]}, respectively. On the high-balance portfolio the same rules added {c['net']:,} offers and raised proposed lending by {millions(c['delta_amount'])[1:]}."
    bridge=(f"In the high-balance case {c['gained']:,} newly offered applicants added {millions(c['principal_new'])[1:]}. "
            f"The {c['lost']:,} lost offers removed {millions(c['principal_lost'])[1:]}, and applicants with an offer under both policies received {millions(c['principal_change_retained'])[1:]} less in total. "
            f"That leaves {millions(c['delta_amount'])} across the portfolio.")
    cause=(f"For {data['examples']['expansion']['pattern_count']:,} high-balance applicants moving from review to a counteroffer, widening eligibility was enough to reproduce the decision. "
           "Reproducing the actual offer also required the changed product amount limit and counteroffer sizing rules.")
    audit=(f"In {different:,} of {shape['changed_decisions']:,} changed decisions ({percent:.1f}%), the set of policy changes that explained the decision label differed from the set that reproduced the decision, its path and the offered amount.")
    hidden_story=(f"A final-decision check would miss {hidden:,} comparisons with another change. The offer amount changed in {parts['same_decision_amount_changed']:,}. "
                  f"In another {parts['same_decision_and_amount_other_fields_changed']:,}, even the amount stayed the same while reasons or routing changed.")
    guard=byid['CG14']
    unique=data['unique_single_family']
    cap_story=(f"Changing only the product's maximum loan amount reproduced the challenger's decision, route and offer amount in "
               f"{unique['product amount limit']:,} of {shape['changed_decisions']:,} changed decisions ({unique['product amount limit']/shape['changed_decisions']:.1%}). "
               f"The modeled default-risk limits alone explained {unique['modeled default-risk limits']:,}. These frequencies reflect the particular strategies tested.")
    guard_story=(f"In the revolving-credit portfolio, guardrails removed {guard['lost']:,} offers and added {guard['gained']:,}, a net loss of "
                 f"{abs(guard['net']):,} and {millions(guard['delta_amount'])[1:]} in proposed lending. The product amount limit alone reproduced "
                 f"{guard['leading_mechanism_count']:,} of its {guard['decision_changed']:,} decision changes.")
    repeated=data['guardrail_pair_check']
    before=repeated['per_id_checks']['different_starting_decisions']
    size=repeated['paired_application_ids'];r16=byid['CG16']
    require(repeated['effect_vector_sha256']['CG16']==repeated['effect_vector_sha256']['CG17'],'Guardrail effects do not reconcile')
    same=(f"The unsecured and broad loss-severity scenarios each lost {abs(r16['net']):,} net offers and {millions(r16['delta_amount'])[1:]} in principal under the same guardrails. "
          f"Their starting decisions differed for {before:,} application IDs. Checking all {size:,} IDs showed the same change in offer membership and the same change in principal on every ID. "
          "Here, identical portfolio deltas really did reflect the same intervention on two different starting portfolios.")
    learn=[
        'The three expansion runs added offers. The newly offered high-balance requests were large enough to reverse the direction of total proposed lending.',
        'Growth added offers and increased modeled expected loss in both tested settings. In CG02, raising the default-risk limit alone explains 779 of 989 counteroffers labeled elevated risk.',
        'The same tighter default-risk limits explain every final-decision change in these three runs. The near-prime mix lost the most offers of the three.',
        'Tighter affordability reduced offers in all three runs. Higher-rate portfolios lost more proposed dollars than the reference portfolio under the same policy settings.',
        'Selective counteroffers reduced total proposed lending across all three scenarios. A smaller drop in offer count did not imply a proportionately smaller dollar impact.',
        'Product guardrails removed the most offers in the revolving-credit mix. The largest reduction in offered dollars occurred in the unsecured-growth mix.',
        'The baseline sent failed counteroffers to review. The challenger declined them. All 2,219 decision changes followed that rule while offers and proposed dollars stayed level.',
    ]
    def citation(x,text):return f'<a href="{app_url(x["group"],x["application"])}">{escape(text)}</a>'
    sections=[]
    for idx,fam in enumerate(data['families']):
        cards=[]
        for gid in fam['pairs']:
            r=byid[gid];cards.append(f'<tr><th scope="row"><a href="campaign.html#group={gid}">{gid}</a><small>{escape(r["scenario"])}</small></th><td>{r["gained"]:,}</td><td>{r["lost"]:,}</td><td>{count(r["net"])}</td><td>{millions(r["delta_amount"])}</td><td>{millions(r["delta_expected_loss"])}</td></tr>')
        story=''.join(f'<li><a href="{app_url(gid,byid[gid]["leading_mechanism_example"])}">{gid}</a> · {escape(byid[gid]["portfolio_narrative"])}</li>' for gid in fam['pairs'])
        sections.append(f'<details class="family" id="family-{idx+1}"'+(' open' if idx==0 else '')+f'><summary>{escape(fam["family"])} <span>{len(fam["pairs"])} comparison'+('s' if len(fam['pairs'])>1 else '')+f'</span></summary><p>{learn[idx]}</p><div class="scroll"><table><thead><tr><th>Portfolio</th><th>Gained</th><th>Lost</th><th>Net offers</th><th>Offered principal Δ</th><th>Modeled loss Δ</th></tr></thead><tbody>{"".join(cards)}</tbody></table></div><ul>{story}</ul></details>')
    values=[]
    for r in expansion:
        delta=Decimal(r['delta_amount']);extent=max(abs(Decimal(q['delta_amount'])) for q in expansion); width=48*abs(delta)/extent
        bar=f'<i class="bar {"pos" if delta>0 else "neg"}" style="width:{width:.3f}%"></i>'
        values.append(f'<li><a href="campaign.html#group={r["pair"]}">{r["pair"]} · {r["scenario"]}</a><div class="plot" aria-hidden="true">{bar}</div><b>{millions(delta)}</b></li>')
    template=(kit/'reproduction/campaign_insights_template.html').read_text()
    replacements={'LEAD':lead,'REVERSAL':flip,'BRIDGE':bridge,'CAUSE':cause,'CHART':''.join(values),'CAP':cap_story,'GUARD':guard_story,'REPEATED':same,'GUARD_LINK':app_url('CG14',guard['leading_mechanism_example']),'AUDIT':audit,'HIDDEN':hidden_story,'FAMILIES':''.join(sections),
                  'EXAMPLE':citation(data['examples']['expansion'],'Follow a high-balance application'),
                  'REASONS':citation(data['examples']['reasons'],'See why the third reason changed on a $220,000 counteroffer'),
                  'QUEUE':citation(data['examples']['queue'],'Inspect the $80,000 request behind the review rule')}
    for key,value in replacements.items():template=template.replace('@@'+key+'@@',value)
    require('@@' not in template,'Missing insight page field');(kit/'campaign-insights.html').write_text(template,encoding='utf-8')
    header=['# What did the full credit strategy campaign teach us?',lead,'## Counteroffer expansion changed the direction of proposed lending',flip,bridge,cause,
            '[Trace the high-balance case](campaign.html#group=CG20&app=APP-00000001).','## Which policy settings most often explained a decision?',cap_story,guard_story,same,'## Reproducing a decision and reproducing its dollars',audit,hidden_story,
            '## The seven policy families']
    lines=[]
    for ix,fam in enumerate(data['families']):
        lines+=['### '+fam['family'],'',learn[ix],'','| Comparison | Scenario | Net offers | Offered principal Δ | Modeled loss Δ |','|---|---|---:|---:|---:|']
        for gid in fam['pairs']:
            r=byid[gid];lines.append(f"| [{gid}](campaign.html#group={gid}) | {r['scenario']} | {count(r['net'])} | {millions(r['delta_amount'])} | {millions(r['delta_expected_loss'])} |")
        lines+=['',*['- '+byid[g]['portfolio_narrative']+f" [Inspect {g}](campaign.html#group={g}&app={byid[g]['leading_mechanism_example']})." for g in fam['pairs']],'']
    (kit/'CAMPAIGN_FINDINGS.md').write_text('\n\n'.join(header)+'\n\n'+'\n'.join(lines)+'\n## Reading the results\n\nEach pair holds its 50,000 synthetic applications fixed. Counts across comparisons reuse application IDs. Source settings were checked before comparing portfolios. The study observes proposed offers and modeled loss. Actual acceptance, funding, loss and profit would require outcome data.\n',encoding='utf-8')


def main():
    ap=argparse.ArgumentParser(description=__doc__);ap.add_argument('--kit',type=Path,required=True);ap.add_argument('--cds',type=Path,required=True)
    args=ap.parse_args();d=dataset(args.kit,args.cds); report(d,args.kit)
    (args.kit/'reproduction/campaign_insights.json').write_text(json.dumps(d,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
    with (args.kit/'Campaign_Insights.csv').open('w',encoding='utf-8-sig',newline='') as output:
        w=csv.DictWriter(output,fieldnames=list(d['rows'][0]));w.writeheader();w.writerows(d['rows'])
    print(f"Checked {len(d['rows'])} portfolios and {len(d['families'])} policy families.")

if __name__=='__main__':main()
