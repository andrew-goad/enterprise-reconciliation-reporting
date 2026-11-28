"""Run the worked campaign as an offline visitor in Chromium."""
from pathlib import Path
import argparse, base64, json, shutil, struct, tempfile
from playwright.sync_api import sync_playwright
parser=argparse.ArgumentParser(description=__doc__)
parser.add_argument("kit", type=Path, help="Root of an extracted campaign kit")
parser.add_argument("--chromium", type=Path, help="Optional path to a local Chromium executable")
parser.add_argument("--output", type=Path, help="Write a JSON result to this path")
args=parser.parse_args()
root=args.kit.resolve()
temp=tempfile.TemporaryDirectory(prefix="campaign-ui-")
work=Path(temp.name)
pagefile=root/'index.html'
assert pagefile.read_bytes()==(root/'campaign.html').read_bytes(), 'The two supported entry points differ'
detached=work/'preview.html'
shutil.copyfile(pagefile,detached)
summary=json.loads((root/'campaign.json').read_text())
narr=json.loads((root/'narratives.json').read_text())
cells=json.loads((root/'decision_groups.json').read_text())
policies=json.loads((root/'policy_mechanisms.json').read_text())['groups']
attribution=json.loads((root/'reproduction/all_policy_drivers.json').read_text())['groups']
def expected_driver(gid,app_id):
 entry=attribution[gid]
 code=struct.unpack_from('<H',base64.b64decode(entry['app_codes']),2*(int(app_id[4:])-1))[0]
 return entry['rules'][code]
receipts=[]
with sync_playwright() as p:
 br=p.chromium.launch(executable_path=str(args.chromium.resolve()) if args.chromium else None,args=['--no-sandbox'])
 for width,height in [(320,650),(390,844),(768,900),(1440,960)]:
  ctx=br.new_context(viewport={'width':width,'height':height},offline=True)
  pg=ctx.new_page(); errors=[]; network=[]
  pg.on('pageerror',lambda err:errors.append(str(err)))
  pg.on('request',lambda req:network.append(req.url) if req.url.startswith(('http:','https:')) else None)
  pg.goto(pagefile.as_uri(),wait_until='load');pg.locator('#list tr').first.wait_for()
  def nowide():
   assert pg.evaluate('document.documentElement.scrollWidth <= innerWidth'),(width,pg.evaluate('document.documentElement.scrollWidth'))
  nowide()
  assert pg.locator('#group option').count()==20 and pg.locator('#group').input_value()=='CG02'
  assert pg.title()=='Enterprise reconciliation tool · Andrew Goad'
  assert pg.locator('h1').inner_text()=='Enterprise reconciliation tool'
  hero_text=pg.locator('#tool-benefit').inner_text()
  assert hero_text.startswith('Compare two SAS datasets by a shared key')
  assert all(x in hero_text for x in ('Excel worksheet','SQLite table','added or missing records','policy rules'))
  formats=pg.locator('#input-formats summary')
  formats.click()
  assert all(name in pg.locator('#local-formats').inner_text() for name in ('CSV','TSV','Excel','SQLite','.sas7bdat','.xpt, v5 or v8'))
  assert 'assigned SAS library members' in pg.locator('#native-formats').inner_text()
  assert pg.locator('#input-formats p').first.get_attribute('id')=='native-formats'
  assert pg.locator('#local-formats').inner_text().startswith('The local starter reads SAS datasets')
  formats.click()
  assert 'CDS' not in pg.locator('#tool-heading').inner_text() and not pg.locator('#opening #group').count()
  assert pg.locator('#showcase #group').count()==1 and pg.locator('#showcase-heading').inner_text()=='Credit Decisioning Strategy showcase'
  assert pg.locator('#showcase').inner_text().find('synthetic credit applications')>=0
  assert pg.locator('#findings-entry').get_attribute('href')=='campaign-insights.html'
  assert pg.locator('#menu .campaign-insights').get_attribute('href')=='campaign-insights.html'
  insights_checked=False
  if (root/'campaign-insights.html').is_file():
   pg.locator('#findings-entry').click()
   assert pg.url.endswith('/campaign-insights.html') and pg.locator('h1').inner_text().strip()
   pg.go_back();pg.locator('#list button').first.wait_for()
   insights_checked=True
  assert pg.locator('.run-cta').bounding_box()['y']<pg.locator('#showcase-heading').bounding_box()['y']
  assert pg.locator('.run-cta').evaluate("(e)=>!!(e.compareDocumentPosition(document.querySelector('.showcase-link')) & Node.DOCUMENT_POSITION_FOLLOWING)")
  pg.locator('.showcase-link').click()
  assert pg.evaluate("document.activeElement.id==='showcase'")
  pg.evaluate("window.scrollTo(0,0)")
  assert pg.locator('#rec-id').inner_text()=='APP-00037759'
  assert pg.locator('#cell-heading').inner_text()=='Counteroffer to Manual review'
  assert '1,476' in pg.locator('#cell-scope').inner_text()
  start_cta=pg.locator('.run-cta')
  assert start_cta.inner_text()=='Run your own reconciliation' and start_cta.get_attribute('href')=='run-your-own.html'
  cta_rect=start_cta.bounding_box()
  assert cta_rect['y']>=0 and cta_rect['y']+cta_rect['height']<=height
  # Guide documents are verified separately. Here, check the full and detached destinations.
  if (root/'run-your-own.html').is_file():
   start_cta.click()
   assert pg.url.endswith('/run-your-own.html')
   pg.go_back();pg.locator('#list button').first.wait_for()
  assert not pg.locator('#reset').is_visible()
  pg.locator('#group').select_option('CG06')
  assert pg.locator('#reset').is_visible()
  assert '2,219' in pg.locator('#story-heading').inner_text()
  assert '1,867' in pg.locator('#proof-cause').inner_text() and '84.1%' in pg.locator('#proof-cause').inner_text()
  assert pg.locator('#rule-counts dd').all_inner_texts()==['2,219','2,219','0','0']
  assert '$20,500.00' in pg.locator('#rec-assurance').inner_text() and '$40,000.00' in pg.locator('#rec-assurance').inner_text()
  pg.locator('#swap-test summary').click()
  assert 'deliberately altered copy' in pg.locator('#swap-text').inner_text()
  assert 'caught both errors' in pg.locator('#swap-explained').inner_text()
  pg.locator('#swap-after').click()
  assert pg.locator('#rec-id').inner_text()=='APP-00000016' and 'debt-to-income' in pg.locator('#rec-assurance').inner_text()
  for app,clues in [('257', ['payment limit','$11,000.00','$12,293.35']),('702',['$75,000.00','smaller']),('16',['predicted no move'])]:
   pg.locator('#app-id').fill(app);pg.locator('#app-id').press('Enter')
   pg.wait_for_function("id=>document.getElementById('rec-id').textContent===id",arg='APP-'+app.zfill(8))
   reading=pg.locator('#rec-assurance').inner_text()
   assert all(clue in reading for clue in clues),reading
  pg.locator('#reset').click()
  pg.wait_for_function("()=>document.querySelector('#list-summary').textContent.includes('6,884 matching')")
  assert pg.locator('#rec-id').inner_text()=='APP-00037759'
  assert '6,884' in pg.locator('#kpis').inner_text()
  assert pg.locator('#mode-note').is_hidden()
  pg.locator('#app-id').fill('636');pg.locator('#app-id').press('Enter')
  pg.wait_for_function("()=>document.querySelector('#rec-id').textContent==='APP-00000636'")
  pg.locator('#app-ranked-reasons summary').click()
  assert 'Multiple constraints still qualified' in pg.locator('#ranking-change').inner_text()
  assert 'only the modeled default-risk limits' in pg.locator('#ranking-policy-test').inner_text()
  assert all(v in pg.locator('#ranking-input').inner_text() for v in ('17.2976%','8%','16%','10%','20%'))
  assert pg.locator('#ranking-challenger li').nth(3).inner_text()=='Multiple constraints'
  pg.locator('#app-ranked-reasons summary').click()
  cg02=policies['CG02']
  assert pg.locator('#portfolio-driver-head').inner_text()==attribution['CG02']['portfolio']['headline']
  assert pg.locator('#portfolio-driver-patterns').is_visible()
  pg.locator('#portfolio-policy-method > summary').click()
  assert pg.locator('#portfolio-policy-scope').inner_text()==cg02['scope']
  assert all(v in pg.locator('#portfolio-residual').inner_text() for v in ('1,953','3,406','only the debt-to-income limits'))
  assert pg.locator('#policy-settings-link').get_attribute('href').endswith('parameter_snapshot.csv')
  pg.locator('#portfolio-policy-method > summary').click()
  assert '1,410' in pg.locator('#growth-transition').inner_text()
  pg.locator('#growth-transition').click()
  assert pg.locator('#cell-heading').inner_text()=='Counteroffer to Approve'
  assert all(t in pg.locator('#cell-policy-head').inner_text() for t in ('8%','10%','779','989'))
  assert '210' in pg.locator('#cell-policy-detail').inner_text()
  pg.locator('#growth-breakdown summary').click()
  assert pg.locator('#growth-counts strong').all_inner_texts()==['797','342','181','57','24','9']
  assert all(t in pg.locator('#growth-overlap').inner_text() for t in ('180','43%','46%','28','2 needed both'))
  assert '23 counteroffers' in pg.locator('#growth-affordability').inner_text()
  pg.locator('#growth-breakdown summary').click()
  pg.locator('#cell-example').click()
  assert pg.locator('#rec-id').inner_text()==cells['CG02']['COUNTEROFFER']['APPROVE']['example_id']
  assert pg.locator('#app-policy-head').inner_text().strip() and pg.locator('#app-policy-detail').inner_text().strip()
  pg.locator('#cell-field-detail summary').click()
  for example in ('APP-00000011','APP-00000153','APP-00003204'):
   pg.locator('#cell-patterns button').filter(has_text=example).click()
   pg.wait_for_function("id=>document.querySelector('#rec-id').textContent===id",arg=example)
   assert pg.locator('#app-policy-detail').inner_text().strip() and pg.evaluate("document.activeElement.id==='record'")
   assert f'app={example}' in pg.url
   expected={'APP-00000011':('9.2388%','8%','10%','$40,000.00','$500.00','$40,245.87'),
             'APP-00000153':('$65,000.00','$71,500.00','$67,183.12'),
             'APP-00003204':('9.081%','8%','10%','payment target','$31,500.00','$33,057.80')}
   explanation=pg.locator('#app-policy-head').inner_text()+' '+pg.locator('#app-policy-detail').inner_text()
   assert all(x in explanation for x in expected[example]),(example,explanation)
   assert pg.locator('#app-economics').is_visible()
   pg.locator('#app-economics summary').click()
   assert 'requested payment by that share' in pg.locator('#base-economics').inner_text() and 'modeled loss' in pg.locator('#base-economics').inner_text()
   assert 'approved the full' in pg.locator('#challenger-economics').inner_text()
   pg.locator('#app-economics summary').click()
  # Roll back the selection independently of the history so the existing visitor walkthrough starts afresh.
  pg.goto(pagefile.as_uri())
  pg.wait_for_function("()=>document.querySelector('#list-summary').textContent.includes('6,884 matching')")
  assert (root/pg.locator('#release-link a').get_attribute('href')).is_file()
  pg.locator("summary",has_text="Compare all ten fields").click()
  assert pg.locator('#field-bars button').count()==10
  pg.locator("summary",has_text="Compare all ten fields").click()
  pg.locator("summary",has_text="View portfolio totals under both policies").click()
  assert '$' in pg.locator('#amounts').inner_text()
  pg.locator("summary",has_text="View portfolio totals under both policies").click()
  assert pg.locator('#record').inner_text().find('$370,000.00')>=0
  assert '6,884' in pg.locator('#list-summary').inner_text()
  cases=0
  cell_walks=0
  if width==1440:
   for g in summary['groups']:
    pg.locator('#group').select_option(g['id'])
    pg.wait_for_function('''([id,count])=>document.querySelector('#rec-id').textContent===id && document.querySelector('#list-summary').textContent.includes(count+' matching applications')''',arg=[narr[g['id']]['example']['id'],f"{g['decision_changed']:,}"])
    assert pg.locator('#story-heading').inner_text()==narr[g['id']]['headline']
    assert pg.locator('#portfolio-driver-head').inner_text()==attribution[g['id']]['portfolio']['headline']
    assert pg.locator('#portfolio-driver-detail').inner_text()==attribution[g['id']]['portfolio']['detail']
    assert pg.locator('#portfolio-driver-patterns li').count()==min(3,len(attribution[g['id']]['portfolio']['patterns']))
    # Search a late application ID for each policy pair, independent of its saved showcase examples.
    replay_id='APP-00049993'
    pg.locator('#app-id').fill(replay_id);pg.locator('#app-id').press('Enter')
    pg.wait_for_function('id=>document.querySelector("#rec-id").textContent===id',arg=replay_id)
    rule=expected_driver(g['id'],replay_id)
    assert all(pg.locator('#app-driver-'+id).inner_text()==rule[key] for id,key in [('head','label'),('detail','detail'),('scope','scope')])
    assert pg.locator('#app-driver-head').is_visible()
    assert pg.locator('#app-policy-head').inner_text().strip()
    assert pg.locator('#growth-transition').is_visible()==(g['id']=='CG02')
    assert pg.locator('#matrix button').count()==16
    # Exercise every rendered 4-by-4 cell, including the empty and unchanged groups.
    walked=pg.evaluate("""([expected,policies,drivers])=>{
      const $=id=>document.getElementById(id), checks=[];
      for(const row of Object.entries(expected))for(const [to,c] of Object.entries(row[1])){
        const td=document.querySelector('[data-cells="'+row[0]+'/'+to+'"]');
        td.querySelector('button').click();
        if(td.querySelector('button').getAttribute('aria-pressed')!=='true'||$('cell-scope').textContent!==c.narrative.scope||$('cell-content').hidden===!!c.count)throw Error('Group narrative mismatch at '+row[0]+'/'+to);
        if(c.count){
          const policy=policies[row[0]][to], driver=drivers[row[0]][to];
          if($('cell-driver-head').textContent!==driver.headline||$('cell-driver-detail').textContent!==driver.detail||$('cell-driver-patterns').children.length!==Math.min(3,driver.patterns.length))throw Error('Rule replay mismatch at '+row[0]+'/'+to);
          if($('growth-breakdown').hidden){
            if(!$('cell-policy-head').textContent.trim()||$('cell-policy-head').textContent!==policy.headline||$('cell-policy-detail').textContent!==policy.detail)throw Error('Policy narrative mismatch at '+row[0]+'/'+to);
          }else if(!$('cell-policy-head').textContent.includes('779')||!$('cell-policy-detail').textContent.includes('210'))throw Error('Growth replay missing');
          if($('cell-reasons').textContent!==c.narrative.reasons||$('cell-product').textContent!==c.narrative.product||!$('cell-example').textContent.includes(c.example_id)||$('cell-fields').children.length!==10)throw Error('Group evidence mismatch at '+row[0]+'/'+to);
        }
        checks.push(c.count);
      }return checks.length
    }""",[cells[g['id']],policies[g['id']]['cells'],attribution[g['id']]['cells']])
    assert walked==16
    cell_walks+=walked
    assert pg.locator('#reason-pattern').inner_text().strip()
    assert pg.locator('#rule-proof').is_visible()==(g['id']=='CG06')
    assert pg.locator('#size-proof').is_visible()==(g['id']=='CG18')
    pg.locator('#group').select_option('CG02' if g['id']!='CG02' else 'CG06')
    pg.locator('#group').select_option(g['id'])
    assert pg.locator('#public-case').get_attribute('href').find(g['id'])>0
    cases+=1
   pg.locator('#group').select_option('CG02')
  pg.locator('button[aria-label="Counteroffer to Manual review, 1,476 applications"]').focus()
  pg.keyboard.press('Enter')
  pg.wait_for_function('''()=>document.querySelector('#list-summary').textContent.includes('1,476 matching')''')
  assert pg.locator('#filter').input_value()=='transition'
  assert pg.evaluate("document.activeElement.id==='cell-story'")
  current_cell=cells['CG02']['COUNTEROFFER']['MANUAL_REVIEW']
  scoped_url=pagefile.as_uri()+pg.locator('#cell-link').get_attribute('href')
  pg.goto(scoped_url)
  pg.wait_for_function("()=>document.activeElement.id==='cell-story'")
  pg.locator('#cell-field-detail summary').click()
  assert '$81,625,000.00' in pg.locator('#cell-principal').inner_text()
  assert '561' in pg.locator('#cell-patterns').inner_text()
  assert pg.locator('#cell-patterns tr').count()==min(3,current_cell['pattern_count'])
  pg.locator('#cell-field-detail summary').click()
  assert current_cell['narrative']['terms']==pg.locator('#cell-terms').inner_text()
  pg.locator('#cell-example').click()
  assert pg.locator('#rec-id').inner_text()==current_cell['example_id'] and pg.evaluate("document.activeElement.id==='record'")
  pg.reload();pg.locator('#cell-list').wait_for()
  assert '1,476' in pg.locator('#cell-scope').inner_text() and pg.locator('#rec-id').inner_text()==current_cell['example_id']
  pg.locator('#cell-list').click()
  pg.wait_for_function("()=>document.activeElement.id==='applications' && document.getElementById('list-summary').textContent.includes('1,476 matching')")

  pg.locator('#next').click()
  pg.wait_for_function("()=>document.querySelector('#list-summary').textContent.startsWith('9–16')")
  pg.locator('#filter').select_option('field');pg.locator('#field').select_option('approved')
  pg.wait_for_function("()=>document.querySelector('#list-summary').textContent.includes('15,692 matching')")
  pg.locator('#list button').first.click()
  pg.wait_for_function("()=>document.activeElement.id==='record'")
  pg.locator('#changed-only').check()
  assert pg.locator('#details tr:not(.changed)').count()==0
  pg.locator('#app-id').fill('37759');pg.locator('#app-id').press('Enter')
  pg.wait_for_function("()=>document.querySelector('#rec-id').textContent==='APP-00037759'")
  assert 'app=APP-00037759' in pg.url
  pg.reload();pg.wait_for_function("()=>document.querySelector('#rec-id').textContent==='APP-00037759'")
  pg.locator('#app-id').fill('99999'); pg.locator('#app-id').press('Enter'); assert 'Enter an application ID' in pg.locator('#search-message').inner_text()
  pg.locator('#look-all').click();assert pg.locator('#all-pairs tr').count()==20
  pg.locator('#all-pairs button').filter(has_text='CG06').click()
  pg.wait_for_function("()=>document.querySelector('#group').value==='CG06'")
  pg.locator('#filter').select_option('offer')
  pg.wait_for_function("()=>document.querySelector('#list-summary').textContent.includes('No applications')")
  assert pg.locator('#record').is_hidden()
  pg.locator('#menu summary').focus();pg.keyboard.press('Enter')
  pg.locator('#menu nav a').filter(has_text='Comparison rules').click()
  assert pg.evaluate("document.activeElement.id==='rules'") and not pg.locator('#menu').evaluate('(e)=>e.open')
  nowide()
  # Direct case route, plus genuine browser Back and Forward between two pairs.
  pg.goto(pagefile.as_uri()+'#group=CG14&app=APP-00050000')
  pg.wait_for_function("()=>document.querySelector('#rec-id').textContent==='APP-00050000'")
  pg.locator('#group').select_option('CG20')
  pg.wait_for_function("()=>document.querySelector('#pair-source').textContent.startsWith('CG20')")
  pg.go_back();pg.wait_for_function("()=>document.querySelector('#group').value==='CG14' && document.querySelector('#rec-id').textContent==='APP-00050000'")
  pg.go_forward();pg.wait_for_function("()=>document.querySelector('#group').value==='CG20'")
  assert not errors,errors;assert not network,network
  pg.goto(detached.as_uri()+'#group=CG18&app='+narr['CG18']['example']['id'])
  assert pg.locator('#mode-note').is_visible() and pg.locator('#rec-id').inner_text()==narr['CG18']['example']['id']
  assert pg.evaluate("document.activeElement.id==='record'")
  assert pg.locator('#browse').is_hidden()
  assert pg.locator('.run-cta').get_attribute('href') == 'https://andrew-goad.github.io/enterprise-reconciliation-reporting/run-your-own.html'
  assert pg.locator('#findings-entry').get_attribute('href') == 'https://andrew-goad.github.io/enterprise-reconciliation-reporting/campaign-insights.html'
  assert '$9.84' in pg.locator('#size-decision').inner_text()
  assert '23,243' in pg.locator('#size-scope').inner_text()
  pg.locator('summary',has_text='What stayed the same?').click()
  pg.locator('#amount-example').click()
  assert pg.locator('#rec-id').inner_text()=='APP-00000001'
  assert '$9.84' not in pg.locator('#rec-assurance').inner_text()
  pg.locator('#control-example').click()
  assert 'All ten' in pg.locator('#rec-assurance').inner_text()
  assert pg.locator('#app-economics').is_hidden() and pg.locator('#rec-other-fields').is_hidden()
  pg.locator('summary',has_text='Where did the dollars go?').click()
  assert '$252.80 million' in pg.locator('#principal-bridge').inner_text()
  pg.locator('#group').select_option('CG02')
  assert pg.locator('#rec-id').inner_text()=='APP-00037759'
  pg.locator('#growth-transition').click()
  assert '210' in pg.locator('#cell-policy-detail').inner_text()
  pg.locator('#growth-breakdown summary').click()
  assert pg.locator('#growth-counts strong').all_inner_texts()==['797','342','181','57','24','9']
  assert all(t in pg.locator('#growth-overlap').inner_text() for t in ('180','43%','46%','28','2 needed both'))
  assert '23 counteroffers' in pg.locator('#growth-affordability').inner_text()
  pg.locator('#growth-breakdown summary').click()
  pg.locator('#cell-example').click()
  assert pg.locator('#rec-id').inner_text()==cells['CG02']['COUNTEROFFER']['APPROVE']['example_id']
  assert pg.locator('#app-policy-head').inner_text().strip() and pg.locator('#app-policy-detail').inner_text().strip()
  pg.locator('#cell-field-detail summary').click()
  for example in ('APP-00000011','APP-00000153','APP-00003204'):
   pg.locator('#cell-patterns button').filter(has_text=example).click()
   pg.wait_for_function("id=>document.querySelector('#rec-id').textContent===id",arg=example)
   assert pg.locator('#app-policy-detail').inner_text().strip() and pg.evaluate("document.activeElement.id==='record'")
   assert f'app={example}' in pg.url
   expected={'APP-00000011':('9.2388%','8%','10%','$40,000.00','$500.00','$40,245.87'),
             'APP-00000153':('$65,000.00','$71,500.00','$67,183.12'),
             'APP-00003204':('9.081%','8%','10%','payment target','$31,500.00','$33,057.80')}
   explanation=pg.locator('#app-policy-head').inner_text()+' '+pg.locator('#app-policy-detail').inner_text()
   assert all(x in explanation for x in expected[example]),(example,explanation)
   assert pg.locator('#app-economics').is_visible()
   pg.locator('#app-economics summary').click()
   assert 'requested payment by that share' in pg.locator('#base-economics').inner_text() and 'modeled loss' in pg.locator('#base-economics').inner_text()
   assert 'approved the full' in pg.locator('#challenger-economics').inner_text()
   pg.locator('#app-economics summary').click()
  pg.locator('button[aria-label="Approve to Decline, 0 applications"]').click()
  assert pg.locator('#cell-driver-head').is_hidden()
  assert pg.locator('#cell-content').is_hidden() and 'None' in pg.locator('#cell-scope').inner_text() and pg.locator('#record').is_hidden()
  pg.reload()
  assert pg.locator('#cell-heading').inner_text()=='Approve to Decline' and pg.locator('#record').is_hidden()
  pg.locator('button[aria-label="Counteroffer to Manual review, 1,476 applications"]').click()
  assert pg.locator('#cell-list').is_hidden() and pg.locator('#cell-example').is_visible()
  pg.locator('#cell-example').click()
  assert pg.locator('#rec-id').inner_text()==cells['CG02']['COUNTEROFFER']['MANUAL_REVIEW']['example_id']
  nowide();receipts.append({'width':width,'height':height,'full':'pass','detached':'pass','group_walks':cases,'decision_cell_walks':cell_walks,'opens_cg02':'pass','run_guide_visible_above_fold':'pass','reusable_tool_before_cds_showcase':'pass','cross_format_example_before_showcase':'pass','sas_dataset_first':'pass','portfolio_group_application_policy_evidence':'pass','cg02_counteroffer_approval_full_and_detached':'pass','application_driver_search_by_policy':cases,'campaign_insights_navigation':'pass' if insights_checked else 'awaiting staged synthesis','cell_examples_full_and_detached':'pass','zero_cell_reload':'pass','field_filter':15692,'matrix_filter':1476,'zero_offer_filter':'CG06','independent_cg06_routing_and_app_traces':'pass','swapped_case_fixture':'pass','cg18_independent_sizing_and_principal_bridge':'pass','unchanged_case_evidence':'pass','keyboard':'pass','automatic_web_requests':network,'script_errors':errors})
  ctx.close()
 br.close()
if args.output: args.output.write_text(json.dumps(receipts,indent=2)+'\n')
temp.cleanup()
print(json.dumps(receipts))
