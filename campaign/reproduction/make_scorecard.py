"""Write a four-page owner scorecard and a CSV from the verified campaign results.
python make_scorecard.py campaign.json narratives.json OUTPUT_FOLDER
Rendering the PDF requires reportlab. The main reconciliation replay uses only Python's standard library.
"""
import argparse
import csv
from decimal import Decimal
import json
from pathlib import Path
from urllib.parse import urlencode
from opening_case import IDS, opening_case, opening_url
from decision_groups.build_decision_groups import csv_rows
from reportlab.lib.colors import HexColor
from reportlab.lib.pagesizes import letter
from reportlab.pdfbase.pdfmetrics import stringWidth
from reportlab.pdfgen.canvas import Canvas

parser=argparse.ArgumentParser(description=__doc__)
parser.add_argument('campaign',type=Path)
parser.add_argument('narratives',type=Path)
parser.add_argument('destination',type=Path)
parser.add_argument('--audit-stories', type=Path, help='Defaults to audit_stories.json alongside the campaign JSON')
parser.add_argument('--routing-check', type=Path, help='Defaults to cg06_rule_check.json alongside the campaign JSON')
parser.add_argument('--sizing-check', type=Path, help='Defaults to cg18_rule_check.json alongside the campaign JSON')
args=parser.parse_args()
source_dir = args.campaign.parent
def load_evidence(explicit, filename):
    return json.loads((explicit or source_dir / filename).read_text(encoding='utf-8'))
stories = load_evidence(args.audit_stories, 'audit_stories.json')
routing = load_evidence(args.routing_check, 'cg06_rule_check.json')
mechanisms = load_evidence(None, 'policy_mechanisms.json')['groups']
all_cells = load_evidence(None, 'decision_groups.json')
drivers = load_evidence(None, 'reproduction/all_policy_drivers.json')['groups']
cg02_drivers = load_evidence(None, 'reproduction/cg02_drivers.json')

def driver_columns(detail, observed_count):
    if detail['count'] != observed_count:
        raise ValueError('Policy replay and scorecard count disagree')
    patterns = detail['patterns']
    if sum(pattern['count'] for pattern in patterns) != observed_count:
        raise ValueError('Policy replay categories do not reconcile to the group')
    return {
        'policy_replay_result': detail['headline'] if observed_count else 'No applications followed this transition.',
        'policy_replay_explanation': detail['detail'] if observed_count else '',
        'policy_replay_coverage': observed_count,
        'policy_replay_patterns': json.dumps(patterns, ensure_ascii=False, separators=(',',':')) if patterns else '',
    }

replay_keys = list(driver_columns({'count':0,'patterns':[]},0))

sizing = load_evidence(args.sizing_check, 'cg18_rule_check.json')['CG18']

data=json.loads(args.campaign.read_text())
notes=json.loads(args.narratives.read_text())
dest=args.destination
dest.mkdir(exist_ok=True,parents=True)
groups={g['id']:g for g in data['groups']}
assert set(groups)==set(notes) and sum(g['matched'] for g in groups.values())==data['totals']['matched']
fields=['id','name','baseline_run','challenger_run','source_run','matched','decision_changed','any_output_changed','baseline_offers','challenger_offers','gained','lost','offer_changed','net','baseline_amount','challenger_amount','delta_amount','baseline_expected_loss','challenger_expected_loss','delta_expected_loss']
audit_fields = ['recorded_pattern_description', 'recorded_pattern_count', 'changed_decision_denominator',
                'recorded_baseline_decision', 'recorded_challenger_decision', 'recorded_baseline_reason',
                'recorded_challenger_reason', 'recorded_pattern_example_id', 'same_decision_other_fields_changed',
                'same_decision_changed_offer_amount', 'all_ten_fields_unchanged', 'unchanged_example_id']
assert set(groups) == set(stories)
with (dest/'Campaign_Scorecard.csv').open('w',newline='',encoding='utf-8-sig') as stream:
    writer = csv.DictWriter(stream, fieldnames=fields+['portfolio_narrative','policy_rule_summary','policy_rule_detail','example_id']+replay_keys+audit_fields, extrasaction='ignore')
    writer.writeheader()
    for key, group in groups.items():
        note, audit = notes[key], stories[key]
        driver, unchanged = audit['driver'], audit['unchanged']
        assert driver['denominator'] == group['decision_changed']
        assert unchanged['all_fields'] + group['any_output_changed'] == group['matched']
        writer.writerow(dict(group,
            portfolio_narrative=' '.join(note[k] for k in ['headline','movement','concentration','exposure']),
            policy_rule_summary=mechanisms[key]['portfolio']['headline'],
            policy_rule_detail=mechanisms[key]['portfolio']['detail'],
            example_id=note['example']['id'], recorded_pattern_description=audit['recorded_explanation'],
            recorded_pattern_count=driver['count'], changed_decision_denominator=driver['denominator'],
            recorded_baseline_decision=driver['baseline_decision'], recorded_challenger_decision=driver['challenger_decision'],
            recorded_baseline_reason=driver['baseline_reason'], recorded_challenger_reason=driver['challenger_reason'],
            recorded_pattern_example_id=driver['app_id'], same_decision_other_fields_changed=unchanged['decision_only'],
            same_decision_changed_offer_amount=unchanged['same_decision_changed_amount'],
            all_ten_fields_unchanged=unchanged['all_fields'], unchanged_example_id=unchanged['app_id'],
            **driver_columns(drivers[key]['portfolio'],group['matched'])))

# Keep the portable decision-pair table useful apart from the interactive exhibit.
# Build its original evidence columns from the canonical cell JSON on every run.
cell_records = []
for record in csv_rows(all_cells):
    key = record['comparison']
    proof = mechanisms[key]['cells'][record['baseline']][record['challenger']] if record['count'] else None
    record['policy_rule_summary'] = proof['headline'] if record['count'] else 'No applications followed this transition.'
    record['policy_rule_detail'] = proof['detail'] if record['count'] else ''
    driver_cell = drivers[key]['cells'][record['baseline']][record['challenger']]
    record.update(driver_columns(driver_cell,record['count']))
    record['focused_policy_test'] = ''
    if (key,record['baseline'],record['challenger']) == ('CG02','COUNTEROFFER','APPROVE'):
        risk = cg02_drivers['minimal_changes_for_approval_by_reason']['risk']
        one = risk['default_risk_ceiling']
        record['focused_policy_test'] = (
            f"Among {sum(risk.values()):,} counteroffers labeled elevated risk, {one:,} qualified by raising the risk limit from 8% to 10% alone. "
            f"The other {sum(risk.values())-one:,} required at least one additional change to the debt-to-income limit or product amount limit."
        )
    cell_records.append(record)
with (dest / 'Decision_Group_Scorecard.csv').open('w', newline='', encoding='utf-8-sig') as stream:
    writer = csv.DictWriter(stream, fieldnames=cell_records[0])
    writer.writeheader()
    writer.writerows(cell_records)

ink='#17363D'; grey='#46616A'; teal='#006E64'; pale='#EDF5F1'; rust='#95552C'; rule='#CFDCD9'; white='#FFFFFF'
c=Canvas(str(dest/'CDS_Campaign_Scorecard.pdf'),pagesize=letter,invariant=1)
c.setTitle('Enterprise reconciliation tool | CDS campaign scorecard')
c.setAuthor('Andrew Goad portfolio')
def text(x,y,s,size=10,font='Helvetica',color=ink,right=False):
    c.setFillColor(HexColor(color));c.setFont(font,size)
    (c.drawRightString if right else c.drawString)(x,y,s)
def line(y,x=40,end=572,color=rule):
    c.setStrokeColor(HexColor(color));c.line(x,y,end,y)
def block(s,x,y,width,size=11,leading=16,font='Helvetica',color=ink):
    words=s.split(); out=[]
    for word in words:
        if out and stringWidth(' '.join(out+[word]),font,size)>width:
            text(x,y,' '.join(out),size,font,color);y-=leading;out=[]
        out.append(word)
    if out:text(x,y,' '.join(out),size,font,color);y-=leading
    return y
def header(page,title,kicker):
    text(40,753,'Andrew Goad',12,'Helvetica-Bold');text(572,754,'Enterprise Reconciliation Reporting',9,'Helvetica',grey,True);line(741,color=teal)
    text(40,717,kicker,9,'Helvetica-Bold',teal);text(40,681,title,27,'Times-Bold')
    line(38);text(40,23,'Credit Decisioning Strategy Simulator  /  Synthetic campaign',8,'Helvetica',grey);text(572,23,f'{page} / 4',8,'Helvetica',grey,True)
def readable(n):return f'{n:,}'
def dollars_m(amount):return f'{Decimal(amount)/Decimal(1000000):+,.2f}M'
def pair_url(group, app=None, baseline=None, challenger=None):
    query = {'group': group}
    if app:
        if not all_cells[group][baseline][challenger]['count']:
            raise ValueError(f'No recorded decisions for {group} {baseline} to {challenger}')
        query.update(app=app, filter='transition', **{'from': baseline, 'to': challenger})
    return 'https://andrew-goad.github.io/enterprise-reconciliation-reporting/#' + urlencode(query)
def link(x,y,label,url):
    text(x,y,label,9,'Helvetica-Bold',teal)
    c.linkURL(url,(x,y-2,x+stringWidth(label,'Helvetica-Bold',9),y+10),relative=0)
def usd(value,places=0):
    return f'${Decimal(value):,.{places}f}'


cells = all_cells['CG02']['COUNTEROFFER']
upgrades = cells['APPROVE']
risk_counts = cg02_drivers['minimal_changes_for_approval_by_reason']['risk']
risk_alone = risk_counts['default_risk_ceiling']
risk_total = sum(risk_counts.values())
risk_example = cg02_drivers['examples'][upgrades['example_id']]
risk_limits = [f'{Decimal(p):.0%}' for p in cg02_drivers['policy']['default_risk_ceilings']]
review = cells['MANUAL_REVIEW']
stable = cells['COUNTEROFFER']
cg02 = groups['CG02']
root_url = 'https://andrew-goad.github.io/enterprise-reconciliation-reporting/'
header(1,'Enterprise reconciliation tool','CDS SHOWCASE   /   CG02 BASELINE VS. GROWTH')
block("Use this tool to compare two SAS datasets by a shared key. In this example, the key is the application ID. The bank wants to know who a policy change would actually move.",40,654,530,size=10,leading=14)
case = opening_case(source_dir)
text(40,607,'Two applicants at the same cutoff. Who moves?',18,'Times-Bold')
y=block(f"Both applicants had debt payments equal to {case['dti']} of income. The Baseline decline floor was {case['floor']}. Raising it to {case['dti']} still declined both because equality triggered the rule. At {case['above']}, one application went to manual review. The other stayed declined because a higher-priority rule still applied.",40,585,530,size=10.5,leading=14)
link(40,y-1, f'{IDS[0]} / moved to review',root_url+opening_url(IDS[0]))
link(300,y-1, f'{IDS[1]} / remained declined',root_url+opening_url(IDS[1]))
text(40,502,'Why did 1,410 counteroffers become full approvals?',19,'Times-Bold')
risk_baseline = sum(pattern['count'] for cell in cells.values() for pattern in cell['reason_patterns']
                    if pattern['baseline'] == 'COUNTEROFFER_ELEVATED_SYNTHETIC_RISK')
y=block(f"Of the {risk_baseline:,} Baseline counteroffers citing elevated risk, {risk_total:,} became full approvals. Raising the approval risk ceiling from {risk_limits[0]} to {risk_limits[1]} was enough for {risk_alone:,} of these {risk_total:,}. The other {risk_total-risk_alone:,} also needed a higher limit on debt relative to income, the loan amount, or both.",40,477,530,size=10.5,leading=15)
y=block(f"One auto applicant requested {usd(risk_example['requested_amount'],2)}. The same {Decimal(risk_example['estimated_default_probability']):.4%} risk estimate exceeded the old cutoff and passed the new one. The baseline rounded the counteroffer down to {usd(risk_example['baseline_offer'])}. Growth approved the request in full.",40,y-5,530,size=10.5,leading=15)
link(40,y-5,'Inspect the loan and both policies',pair_url('CG02',upgrades['example_id'],'COUNTEROFFER','APPROVE'))
line(354)
text(40,331,'What happened to the other baseline counteroffers?',15,'Times-Bold')
y=block(f"Of {review['baseline_count']:,} original counteroffers, {review['count']:,} moved to manual review, removing {usd(Decimal(review['baseline_cents']) / 100)} in proposed offers. Another {stable['count']:,} kept their counteroffer decision. Within that group {stable['principal_increased']:,} received more, adding {usd(Decimal(stable['delta_cents'])/100)} in principal.",40,310,530,size=10.4)
link(40,y-4,'Inspect a move to review',pair_url('CG02',review['leading_reason']['app_id'],'COUNTEROFFER','MANUAL_REVIEW'))
link(263,y-4,'Inspect a larger counteroffer',pair_url('CG02',stable['example_id'],'COUNTEROFFER','COUNTEROFFER'))
line(235)
block(f"Across all {cg02['matched']:,} applications, {cg02['gained']:,} gained an offer and {cg02['lost']:,} lost one. Growth made {cg02['net']:,} more offers overall.",40,216,530,size=10,leading=14)
text(40,176,'Run your own reconciliation',16,'Times-Bold')
block('Start with two named SAS datasets, such as two monthly snapshots. The portable runner can also compare different source formats, such as an Excel worksheet and a SQLite table. The run guide includes examples and setup.',40,155,530,size=10,leading=14)
link(40,104,'Open the run guide',root_url+'run-your-own.html')
link(260,104,'Business requirements and validation',root_url+'documentation.html')
link(40,80,'What did the 20 comparisons teach us?',root_url+'campaign-insights.html')
text(40,60,'The campaign uses simulated offers. The amounts describe proposed credit.',9,'Helvetica',grey)
c.showPage()

header(2,'Did the right applications change?','CDS CAMPAIGN  /  AUDIT FINDINGS')
block('Twenty policy comparisons each follow 50,000 synthetic applications. A reason code shows what the engine recorded. The two cases below use the policy settings and application data to check what should have happened.',40,652,530)

text(40,577,'CG06   /   MANUAL REVIEW REDUCTION',9,'Helvetica-Bold',teal)
text(40,550,'Why did fewer cases reach a reviewer?',20,'Times-Bold')
counts = routing['counts']
expected = counts['expected_change']
observed = counts['expected_and_observed']
wrong = sum(counts[key] for key in ('expected_but_missing','unexpected_change','wrong_transition'))
c.setFillColor(HexColor(pale)); c.roundRect(40,475,532,55,5,fill=1,stroke=0)
for x,val,caption in [(51,expected,'expected to move'),(228,observed,'moved from review to decline'),(417,wrong,'missed, extra or wrong moves')]:
    text(x,504,readable(val),22,'Times-Bold',teal); text(x,486,caption,9,'Helvetica',ink)
row = routing['examples']['expected_change']
test = row['test']
block(f"The rule changed what happened after a counteroffer failed. Recomputing eligibility from the original inputs identified {readable(expected)} applications before the outcomes were examined. The other {readable(counts['expected_no_change'])} were expected to keep their decision.",40,454,530)
block(f"For one {usd(test['request'])} auto-loan request, the largest amount the risk limit supported was {usd(test['rounded_ceiling'])}. The policy required at least {usd(test['minimum_viable'])}. Both policies ruled out an offer. The baseline sent the case to review, and the challenger declined it.",40,394,530)
link(40,340,'Inspect the auto-loan decision',pair_url('CG06',row['application_id'],row['observed_baseline'],row['observed_challenger']))
line(324)
featured = sizing['featured']
old, new = featured['baseline'], featured['challenger']
text(40,301,'CG18   /   COUNTEROFFER EXPANSION',9,'Helvetica-Bold',teal)
text(40,274,'How close was the offer to failing?',20,'Times-Bold')
block(f"The recorded reason for a {usd(new['rounded'])} counteroffer on a {usd(featured['requested'],2)} personal-loan request was affordability. Rebuilding the calculation shows the modeled loss limit set the maximum under both policies.",40,251,530)
# Keep right-aligned monetary columns at the same x positions across both rows.
for x,name in [(40,'Policy'),(305,'Maximum after rounding'),(449,'Minimum required'),(572,'Result')]:
    text(x,196,name,9,'Helvetica-Bold',ink,right=(x!=40))
line(187,color=teal)
for y,side,label,result in [(170,old,'Baseline','Review'),(148,new,'Challenger','Counteroffer')]:
    text(40,y,label,10,'Helvetica-Bold')
    text(305,y,usd(side['rounded']),10,'Helvetica',ink,True)
    text(449,y,usd(side['floor'],2),10,'Helvetica',ink,True)
    text(572,y,result,10,'Helvetica',ink,True)
line(138)
cohort = sizing['totals']
block(f"The minimum fell from {Decimal(old['floor_pct']):.0f}% to {Decimal(new['floor_pct']):.0f}% of the request. This offer cleared it by {usd(new['margin'],2)}. Across the portfolio, {cohort['gained_offer_both_tested']:,} of {cohort['gained_offer']:,} new offers went to applicants tested for a counteroffer under both policies. All {cohort['gain_new_offer_below_former_floor']:,} offers fell below the former minimum.",40,117,530,size=10,leading=15)
link(40,68,'Inspect the personal-loan decision',pair_url('CG18',featured['application'],old['observed_decision'],new['observed_decision']))
c.showPage()

short=['Baseline / tighter risk','Baseline / growth','Baseline / tighter affordability','Baseline / selective counteroffers','Baseline / product guardrails','Baseline / review reduction','Rates +200 bp / tighter affordability','Rates +300 bp / tighter affordability','Rates -200 bp / growth','Near-prime / tighter risk','Near-prime / selective counteroffers','Credit stress / tighter risk','Unsecured growth / product guardrails','Revolving expansion / product guardrails','High balance / selective counteroffers','Unsecured severity / product guardrails','Broad LGD stress / product guardrails','Baseline / counteroffer expansion','Near-prime / counteroffer expansion','High balance / counteroffer expansion']
for start in [0,10]:
    page=3+start//10
    header(page,'Portfolio scorecard',f'BASELINE TO CHALLENGER  /  COMPARISONS {start+1} TO {start+10}')
    block('Gained and lost count people crossing into or out of a simulated offer within each pair. Principal is the change in the total amount offered across that pair. Read each row as a separate strategy experiment.',40,652,530)
    text(40,583,'Pair and scenario / policy',9,'Helvetica-Bold')
    for xx,caption in [(311,'Decision'),(380,'Gained'),(438,'Lost'),(499,'Net'),(572,'Principal')]:
        text(xx,583,caption,9,'Helvetica-Bold',ink,True)
    line(574,color=teal)
    for j,(g,label) in enumerate(zip(list(groups.values())[start:start+10],short[start:start+10])):
        y=551-j*40
        link(40,y,g['id'],pair_url(g['id']));text(40,y-13,label,9,'Helvetica',ink)
        for xx,key in [(311,'decision_changed'),(380,'gained'),(438,'lost'),(499,'net')]:
            n=g[key];v=(f'{n:+,}' if key=='net' and n else f'{n:,}')
            text(xx,y-6,v,10,'Helvetica',ink,True)
        text(572,y-6,dollars_m(g['delta_amount']),9.5,'Helvetica',ink,True)
        line(y-21)
    para='Each decision count reflects a change in final category. An approval can become a counteroffer while the applicant still has an offer. Terms and reasons can also change with no change in category. The explorer shows these differences separately.'
    text(40,126,'How to read the differences',14,'Times-Bold')
    block(para,40,106,530,size=10,leading=14)
    c.showPage()
c.save()
