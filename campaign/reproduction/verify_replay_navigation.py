"""Exercise real replay suggestions and PDF links using the archived decisions.

Run with a campaign or staged site directory. Requires Playwright, Chromium and pypdf.
python reproduction/verify_replay_navigation.py . --browser PATH_TO_CHROMIUM --output navigation.json
"""
import argparse
import json
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import parse_qs, urlencode, urlsplit

from playwright.sync_api import sync_playwright
from pypdf import PdfReader


# Use the shipped renderer to create and click controls. Independently derive eligibility
# from the archived membership bitmap, recorded decisions and three policy-probe results.
SWEEP = """async group => {
    const pairs = window.CDSBorderlineData.study.comparisons;
    const membership = window.CDSBorderlineData.membership;
    const pair = pairs.find(item => item.id === group);
    const labels = {APPROVE:'Approve',COUNTEROFFER:'Counteroffer',MANUAL_REVIEW:'Manual review',DECLINE:'Decline'};
    const names = {approve_max_estimated_pd_proxy:'Approval · default risk',approve_max_dti:'Approval · debt-to-income',decline_min_dti:'Decline · debt-to-income'};
    const scopes = ['inside','cleared'], sides = ['either','baseline','challenger'];
    const records = new Map();
    let selections=0, suggestions=0;
    function check(test, message) { if (!test) throw Error(group+' '+message); }
    for (const scope of scopes) {
      const cohort=scope==='inside'?membership:membership.cleared_approval;
      const eligible=[];
      for (const measure of pair.gates) {
        const gate=cohort.runs[measure.run].gates.find(g=>g.parameter===measure.parameter);
        if (!gate) continue;
        const bits=atob(gate.bits);
        for (const c of [...Object.values(measure.neighbors), ...measure.demonstrations]) {
          if (!c || new Set([c.replay_below,c.replay_at,c.replay_above].filter(Boolean)).size<2) continue;
          const i=Number(c.id.slice(4))-1;
          if ((bits.charCodeAt(i>>3)&(1<<(i&7)))===0) continue;
          eligible.push({side:measure.side, rule:gate.parameter, id:c.id, outcome:c[measure.side+'_decision']});
        }
      }
      for (const side of sides) for (const rule of ['all',...Object.keys(names)]) for (const outcome of ['all',...Object.keys(labels)]) {
        const query={scope,side,rule,outcome};
        const context=JSON.stringify(query);
        const possible=eligible.filter(row=>(side==='either'||row.side===side)&&(rule==='all'||rule===row.rule)&&(outcome==='all'||outcome===row.outcome));
        const expected=new Set(possible.map(item=>item.outcome));
        CampaignBorderline.restore(new URLSearchParams(query));
        let selected;
        CampaignBorderline.renderControls(group,id=>{selected=id});
        const buttons=document.querySelectorAll('#border-examples button');
        check(buttons.length===expected.size,'suggestion count '+context);
        for (const button of buttons) {
          selected=null; button.click();
          const {side:tested,rule:gate}=button.dataset;
          const row=possible.find(r=>r.id===selected&&r.side===tested&&r.rule===gate);
          check(row && expected.delete(row.outcome),'wrong application, policy, rule or outcome '+button.textContent+' '+context);
          check(button.textContent===labels[row.outcome]+' · '+selected,'wrong original outcome label '+context);
          if (!records.has(selected)) records.set(selected,await CampaignDrill.get(group,selected));
          const original=records.get(selected);
          check(original[tested].outcome===row.outcome,'outputs disagree with replay '+selected);
          CampaignBorderline.renderRecord(group,original);
          const title=(tested==='baseline'?'Baseline':'Challenger')+' one-rule test · '+names[gate];
          const blocks=[...document.querySelectorAll('#border-test .border-probe')];
          const proof=blocks.find(b=>b.querySelector('h5').textContent===title);
          check(proof && proof.textContent.includes('Changing this cutoff alone changed the final decision'),'missing displayed proof '+context+' '+selected);
          suggestions++;
        }
        selections++;
      }
    }
    return {group,selections,suggestions,distinct_applications:records.size};
}"""

PUBLIC = 'https://andrew-goad.github.io/enterprise-reconciliation-reporting/'
CASES = (
    ('Approve · just cleared', 'APP-00029058','baseline','approve_max_estimated_pd_proxy','APPROVE','cleared','0.0005 percentage points'),
    ('Counteroffer','APP-00036598','baseline','approve_max_estimated_pd_proxy','COUNTEROFFER','inside','full request'),
    ('Manual review','APP-00037795','baseline','approve_max_estimated_pd_proxy','MANUAL_REVIEW','inside','one-rule test'),
    ('Decline · just over','APP-00010877','baseline','decline_min_dti','DECLINE','inside','60.02%'),
    ('Decline · exact cutoff','APP-00010660','challenger','decline_min_dti','DECLINE','inside','$13,500'),
    ('Decline · hard stop','APP-00007635','baseline','decline_min_dti','DECLINE','inside','hard-stop'),
)


def require(condition, context):
    if not condition:
        raise ValueError(context)


def check_record(page, group, app):
    page.wait_for_function("id=>document.querySelector('#rec-id').textContent===id", arg=app)
    return page.evaluate("""async ([group,app])=>{
        const record=await CampaignDrill.get(group,app);
        const from=record.baseline.outcome,to=record.challenger.outcome;
        const cell=document.querySelector('#matrix [aria-pressed="true"]');
        return {group:document.querySelector('#group').value, app:record.applicationId, from,to,
          active:cell.closest('[data-cells]').dataset.cells, count:Number(cell.textContent.replaceAll(',','')),
          link:document.querySelector('#record-group').getAttribute('href')};
    }""", [group,app])


def check_group(record, counts):
    pair=[record['from'],record['to']]
    require(record['active']=='/'.join(pair),record)
    require(record['count']==counts[record['group']][pair[0]][pair[1]]['count'],record)


def pdf_routes(page,root,counts):
    rows=[]
    opening={'APP-00010877':'At the next higher floor the applicant goes to review.',
             'APP-00007635':'This applicant hit an independent hard-stop decline.'}
    expected_apps=set(opening)|{'APP-00000011','APP-00000034','APP-00000001','APP-00000039','APP-00040465'}
    for n,pdfpage in enumerate(PdfReader(root/'CDS_Campaign_Scorecard.pdf').pages,1):
        for ref in pdfpage['/Annots']:
            url=ref.get_object()['/A']['/URI']
            require(url.startswith(PUBLIC),url)
            parts=urlsplit(url[len(PUBLIC):])
            dest=(root/(parts.path or 'index.html')).as_uri()
            page.goto(dest+'#'+parts.fragment)
            q={k:v[0] for k,v in parse_qs(parts.fragment).items()}
            row={'page':n,'url':url}
            if 'group' in q:
                require(page.locator('#group').input_value()==q['group'],q)
            if 'app' in q:
                record=check_record(page,q['group'],q['app'])
                check_group(record,counts)
                if q['app'] in opening:
                    required={'group':'CG02','app':q['app'],'filter':'borderline','side':'baseline','rule':'decline_min_dti','scope':'inside'}
                    require(q==required,q)
                    require(page.locator('#filter').input_value()=='borderline',q)
                    options=page.evaluate('CampaignBorderline.options()')
                    require(options=={'scope':'inside','side':'baseline','rule':'decline_min_dti','outcome':'all'},options)
                    require(opening[q['app']] in page.locator('#border-test').inner_text(),q)
                    require(page.locator('#border-record-summary').inner_text().startswith(q['app']+' meets'),q)
                else:
                    require((q.get('filter'),q.get('from'),q.get('to'))==('transition',record['from'],record['to']),q)
                row.update(app=q['app'],active=record['active'],count=record['count'],filter=q['filter'])
                # Earlier shared URLs contain only group and application. Verify both forms.
                bare=dest+'#'+urlencode({'group':q['group'],'app':q['app']})
                page.goto(bare)
                check_group(check_record(page,q['group'],q['app']),counts)
                page.reload()
                check_group(check_record(page,q['group'],q['app']),counts)
                page.goto((root/'run-your-own.html').as_uri())
                page.go_back()
                check_group(check_record(page,q['group'],q['app']),counts)
            rows.append(row)
    apps=[row['app'] for row in rows if 'app' in row]
    require(len({row['url'] for row in rows})==len(rows)==30 and len(apps)==7 and set(apps)==expected_apps,'PDF destinations missing')
    return rows


def published_borrower_links(page,root,counts):
    class Anchors(HTMLParser):
        def __init__(self):
            super().__init__()
            self.links=[]
        def handle_starttag(self,tag,attributes):
            if tag=='a':
                self.links.append(dict(attributes).get('href') or '')

    targets={}
    for origin in sorted(root.glob('*.html')):
        parser=Anchors()
        parser.feed(origin.read_text(encoding='utf-8'))
        for link in parser.links:
            parts=urlsplit(link)
            query=parse_qs(parts.fragment)
            if parts.netloc or 'app' not in query or 'group' not in query:
                continue
            dest=(root/(parts.path or origin.name)).as_uri()+'#'+parts.fragment
            targets.setdefault(dest,[]).append(origin.name)
    checked=[]
    for dest,origins in targets.items():
        page.goto(dest)
        query={k:v[0] for k,v in parse_qs(urlsplit(dest).fragment).items()}
        record=check_record(page,query['group'],query['app'])
        check_group(record,counts)
        if query.get('filter')=='borderline':
            require(page.locator('#filter').input_value()=='borderline',query)
            selected=page.evaluate('CampaignBorderline.options()')
            require(all(selected[k]==v for k,v in query.items() if k in selected),query)
            require(page.locator('#border-record-summary').inner_text().startswith(query['app']+' meets'),query)
            require(page.locator('#border-test h5').count()>0,query)
        checked.append(dict(group=query['group'],app=query['app'],active=record['active'],origins=origins))
    require(checked,'No internal borrower links were tested')
    return checked


def test_outside_scope(page,root,counts):
    page.goto((root/'index.html').as_uri()+'#group=CG02&filter=transition&from=COUNTEROFFER&to=MANUAL_REVIEW')
    page.locator('#app-id').fill('APP-00000011')
    page.locator('#search button').click()
    original=check_record(page,'CG02','APP-00000011')
    require(original['active']=='COUNTEROFFER/MANUAL_REVIEW' and original['count']==1476,original)
    page.locator('#record-group').click()
    page.wait_for_function("()=>document.querySelector('#cell-heading').textContent==='Counteroffer to Approve' || document.querySelector('#matrix [aria-pressed=true]').closest('[data-cells]').dataset.cells==='COUNTEROFFER/APPROVE'")
    target=check_record(page,'CG02','APP-00000011')
    check_group(target,counts)
    require(page.evaluate("document.activeElement.id")== 'cell-story','Did not take the reader to the group')
    page.reload()
    check_group(check_record(page,'CG02','APP-00000011'),counts)
    page.go_back()
    back=check_record(page,'CG02','APP-00000011')
    require(back['active']==original['active'],back)
    page.go_forward()
    check_group(check_record(page,'CG02','APP-00000011'),counts)
    return {'original_scope':original['active'],'app_group':target['active'],'app_group_count':target['count'],'back_restored_scope':back['active']}


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('kit',type=Path)
    parser.add_argument('--browser',help='Chromium executable; defaults to the Playwright installation')
    parser.add_argument('--output',type=Path)
    args=parser.parse_args()
    kit=args.kit.resolve()
    with sync_playwright() as pw:
        browser=pw.chromium.launch(executable_path=args.browser,args=['--no-sandbox'])
        page=browser.new_page()
        page.goto((kit/'campaign.html').as_uri())
        groups=page.locator('#group option').evaluate_all('os=>os.map(o=>o.value)')
        sweep=[page.evaluate(SWEEP,g) for g in groups if g!='CG02']
        page.goto((kit/'campaign.html').as_uri()+'#group=CG02&filter=borderline')
        counts=page.evaluate("JSON.parse(document.querySelector('#saved').textContent).decisionGroups")
        fixed=[]
        for label,app,side,rule,outcome,scope,proof in CASES:
            page.get_by_role('button',name=label,exact=True).click()
            page.wait_for_function("id=>document.querySelector('#rec-id').textContent===id",arg=app)
            opts=page.evaluate('CampaignBorderline.options()')
            require(opts==dict(side=side,rule=rule,outcome=outcome,scope=scope),opts)
            require(proof in page.locator('#border-test').inner_text(),(app,proof))
            require(page.locator('#border-record-summary').inner_text().startswith(app+' meets'),app)
            record=check_record(page,'CG02',app)
            check_group(record,counts)
            fixed.append(dict(label=label,app=app,active=record['active'],**opts))
        links=pdf_routes(page,kit,counts)
        published=published_borrower_links(page,kit,counts)
        outside=test_outside_scope(page,kit,counts)
        result=dict(browser=browser.version,filter_selections=sum(x['selections'] for x in sweep),
                    rendered_suggestions=sum(x['suggestions'] for x in sweep),groups=sweep,
                    cg02_shortcuts=fixed,pdf_destinations=links,html_borrower_destinations=published,outside_lookup=outside)
        browser.close()
    if args.output:
        args.output.write_text(json.dumps(result,indent=2)+'\n',encoding='utf-8')
    print(result['filter_selections'],'filter combinations;',result['rendered_suggestions'],
          'clicked suggestions;',len(fixed),'CG02 examples;',len(links),'PDF links;',len(published),'distinct public HTML borrower links; history passed')


if __name__=='__main__':
    main()
