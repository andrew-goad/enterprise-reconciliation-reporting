"""Build narratives from complete local campaign indexes and audited policy memberships.

Run from the campaign directory: python reproduction/build_borderline_narratives.py
No network, database or external Python packages required.
"""
import argparse
import base64
import csv
import gzip
import hashlib
import io
import json
from functools import reduce
from operator import or_
from pathlib import Path

CATS = ('APPROVE','COUNTEROFFER','MANUAL_REVIEW','DECLINE')
LABELS = ('modeled-risk approval limit','debt-to-income approval limit','severe debt-to-income decline floor')
FIELDS = ('population','affected','moved','affected_moved','affected_same','outputs_within','only_baseline',
          'only_challenger','both','just_cleared','cleared_overlap')
PUBLIC_FIELDS = dict(zip(FIELDS, (
    'matched_application_comparisons','in_tracked_band','decision_changed','in_band_decision_changed',
    'in_band_decision_held','in_band_any_compared_output_changed','in_band_baseline_only',
    'in_band_challenger_only','in_band_both_policies','just_cleared_approval','just_cleared_also_in_tracked_band'
), strict=True))

def ensure(value,message):
    if not value:
        raise ValueError(message)

def payload(path):
    t=path.read_text(encoding='utf8').strip()
    head='window.CDSCampaignPayload('
    ensure(t.startswith(head) and t.endswith(');'),str(path))
    name,blob=json.loads('['+t[len(head):-2]+']')
    ensure(name==path.stem,'Unexpected payload identity')
    return blob

def bits(run):
    return [int.from_bytes(base64.b64decode(g['bits'],validate=True),'little') for g in run['gates']]

def fmt(n):
    return f'{n:,}'

def rate(n,d):
    return f'{100*n/d:.1f}%'

def generate(root):
    membership=json.loads((root/'reproduction/borderline_membership.json').read_bytes())
    records=json.loads((root/'decision_groups.json').read_bytes())
    meta=payload(root/'drill-data/meta.js')
    result={'campaign':{},'pairs':{}}
    score=[]
    for group,pair in sorted(membership['comparisons'].items()):
        n=membership['application_count']; full=(1<<n)-1
        blob=base64.b64decode(payload(root/'drill-data'/f'index-{group}.js'),validate=True)
        ensure(hashlib.sha256(blob).hexdigest()==meta['indexes'][group]['sha256'],group)
        raw=gzip.decompress(blob)
        ensure(len(raw)==n*3 and list(CATS)==meta['categories'],group)
        cells=[bytearray((n+7)//8) for _ in range(16)]
        changes=bytearray((n+7)//8)
        for i in range(n):
            mark=1<<(i%8); pos=i*3
            cells[raw[pos+2]][i//8] |= mark
            if raw[pos] or raw[pos+1]:
                changes[i//8] |= mark
        masks=[int.from_bytes(c,'little') for c in cells]
        changed=int.from_bytes(changes,'little')
        moved=reduce(or_,(m for i,m in enumerate(masks) if i//4!=i%4),0)
        runs=[pair['baseline_run'],pair['challenger_run']]
        gates=[bits(membership['runs'][r]) for r in runs]
        near=[reduce(or_,g) for g in gates]
        clear=[reduce(or_,bits(membership['cleared_approval']['runs'][r])) for r in runs]
        union=near[0]|near[1]; cleared=clear[0]|clear[1]
        ensure(union.bit_count()==pair['either_count'] and cleared.bit_count()==
               membership['cleared_approval']['comparisons'][group]['either_count'],group)
        all_gates=[(mask,side,g) for side,three in enumerate(gates) for g,mask in enumerate(three)]
        def count(selected):
            population=selected.bit_count(); cohort=selected&union
            counts=[((cohort&mask).bit_count(),side,g) for mask,side,g in all_gates]
            maximum=max(c for c,_,_ in counts)
            return dict(zip(FIELDS,[population,cohort.bit_count(),(selected&moved).bit_count(),
              (cohort&moved).bit_count(),(cohort&~moved).bit_count(),(cohort&changed).bit_count(),
              (selected&near[0]&~near[1]).bit_count(),(selected&near[1]&~near[0]).bit_count(),
              (selected&near[0]&near[1]).bit_count(),(selected&cleared).bit_count(),(cohort&cleared).bit_count()],
              strict=True), top_count=maximum, top=[['baseline' if side==0 else 'challenger',LABELS[g]] for q,side,g in counts if q==maximum and q])
        p=count(full); result['pairs'][group]={'portfolio':p,'cells':{}}
        score.append({'level':'portfolio','comparison':group,**{k:p[k] for k in FIELDS}})
        for i,mask in enumerate(masks):
            a,b=CATS[i//4],CATS[i%4]
            z=count(mask)
            ensure(z['population']==records[group][a][b]['count'] and
                   (mask&changed).bit_count()==records[group][a][b]['any_output_changed'],f'{group} {a} {b}')
            result['pairs'][group]['cells'][a+'|'+b]=z
            score.append({'level':'decision group','comparison':group,'baseline':a,'challenger':b,**{k:z[k] for k in FIELDS}})
        for field in FIELDS:
            ensure(p[field]==sum(v[field] for v in result['pairs'][group]['cells'].values()),f'{group} {field}')
    result['campaign']={k:sum(p['portfolio'][k] for p in result['pairs'].values()) for k in FIELDS}
    score.append({'level':'campaign','comparison':'all 20 comparisons',**result['campaign']})
    export=io.StringIO(newline='')
    public_cols=['level','comparison','baseline','challenger',*PUBLIC_FIELDS.values()]
    writer=csv.DictWriter(export,fieldnames=public_cols)
    writer.writeheader()
    for row in score:
        writer.writerow({PUBLIC_FIELDS.get(k,k):v for k,v in row.items()})
    return result,export.getvalue()

def exhibition(data):
    c=data['campaign']; p=data['pairs']['CG02']['portfolio']; cell=data['pairs']['CG02']['cells']['COUNTEROFFER|APPROVE']
    return f'''<section id="borderline-insights"><h2>Did the cases near a cutoff actually move?</h2>
<p>Across 20 tests, {fmt(c['affected'])} of {fmt(c['population'])} application comparisons fell in at least one of three review bands under either policy. Among those near a cutoff, {fmt(c['affected_moved'])} changed final decision ({rate(c['affected_moved'],c['affected'])}). The other {fmt(c['affected_same'])} kept the same decision. Among all {fmt(c['moved'])} decisions that moved, {rate(c['affected_moved'],c['moved'])} fell in the tracked bands. Each application counts once per comparison. A returning application can count again in another comparison.</p>
<p>In the growth comparison (CG02), {fmt(cell['affected'])} of the {fmt(cell['population'])} applications moving from counteroffer to approval were near a tracked cutoff. For others, look at the actual changed rules. The group replay identifies which policy settings reproduced the outcome. A nearby value alone cannot establish which rule moved the application.</p>
<p>Two applicants had exactly 60.01% debt to income. Raising only the baseline decline floor from 60.01% to 60.02% sent <a href="campaign.html#group=CG02&amp;filter=borderline&amp;side=baseline&amp;rule=decline_min_dti&amp;scope=inside&amp;app=APP-00010877">one to manual review</a>. <a href="campaign.html#group=CG02&amp;filter=borderline&amp;side=baseline&amp;rule=decline_min_dti&amp;scope=inside&amp;app=APP-00007635">The other still hit a hard stop</a>. A separate search found {fmt(c['just_cleared'])} application comparisons approved on a side just below the lower edge of its approval review band. That search covers a 0.01-percentage-point window and counts approvals on either side once per pair. It overlaps the in-band group in {fmt(c['cleared_overlap'])} comparisons (including {fmt(p['cleared_overlap'])} in CG02), so adding the two totals would count those cases twice.</p>
<p><a href="Borderline_Narrative_Scorecard.csv" download>Download portfolio and decision-group counts</a> · <a href="campaign.html#group=CG02&amp;filter=borderline&amp;side=baseline&amp;rule=approve_max_estimated_pd_proxy&amp;scope=cleared&amp;app=APP-00029058">Follow an approval just outside review</a></p></section>'''

def update_html(path,section):
    text=path.read_text(encoding='utf8')
    tag='<section id="borderline-insights">'
    if tag in text:
        start=text.index(tag);end=text.index('</section>',start)+len('</section>')
        text=text[:start]+text[end:];text=text.replace('\n\n<section id="families">','\n<section id="families">')
    anchor='<section id="families">'
    ensure(anchor in text,str(path))
    text=text.replace(anchor,section+'\n'+anchor,1)
    nav='<a href="#borderline-insights">Cutoff decisions</a>'
    if nav not in text: text=text.replace('<a href="#families">',nav+'<a href="#families">',1)
    path.write_text(text,encoding='utf8')

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--campaign',type=Path,default=Path(__file__).resolve().parents[1])
    args=parser.parse_args(); root=args.campaign
    result,score=generate(root)
    (root/'borderline-narrative-data.js').write_text('window.CDSBorderlineNarrativeCounts='+json.dumps(result,separators=(',',':'))+';\n',encoding='utf8')
    (root/'Borderline_Narrative_Scorecard.csv').write_bytes(score.encode('utf-8'))
    section=exhibition(result)
    for name in ('campaign-insights.html','reproduction/campaign_insights_template.html'):
        update_html(root/name,section)
    md=root/'CAMPAIGN_FINDINGS.md'; text=md.read_text(encoding='utf8')
    marker='\n## Borderline decisions across the campaign\n'
    text=text.split(marker)[0].rstrip()+'\n'
    c=result['campaign']
    text+=marker+'\n'+f"{fmt(c['affected_moved'])} of {fmt(c['affected'])} near-cutoff application comparisons changed decision. {fmt(c['affected_same'])} kept their original decision. The denominator counts each application once per comparison across three tracked review bands on both sides. Of the {fmt(c['moved'])} total changed decisions, {rate(c['affected_moved'],c['moved'])} were in those bands. An application can appear in several comparisons. The separately measured approval-edge window contained {fmt(c['just_cleared'])} application comparisons. It uses actual approvals and looks up to 0.01 percentage point below an approval review band. Of these, {fmt(c['cleared_overlap'])} also qualified for an in-band count on either side, including {fmt(result['pairs']['CG02']['portfolio']['cleared_overlap'])} in CG02.\n\n[Read the two 60.01% cases and download the scorecard](campaign-insights.html#borderline-insights).\n"
    md.write_text(text,encoding='utf8')
    print(json.dumps(result['campaign'],sort_keys=True))
if __name__=='__main__': main()
