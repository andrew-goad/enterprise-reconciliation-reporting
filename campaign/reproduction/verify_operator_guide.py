"""Verify the displayed PowerShell sample and local guide links from an extracted campaign package.

Requires Python 3.10+, PowerShell, Playwright/Chromium, and an extracted kit.
On Linux the checker uses the host Python in place of the Windows py -3.12 launcher.
"""
import argparse
import csv
import hashlib
from html.parser import HTMLParser
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
from urllib.parse import unquote, urlsplit

from playwright.sync_api import sync_playwright

class Guide(HTMLParser):
    def __init__(self):
        super().__init__()
        self.links=[]
        self.ids=set()
        self.blocks={}
        self.block=None
    def handle_starttag(self, tag, attrs):
        a=dict(attrs)
        if 'id' in a:
            self.ids.add(a['id'])
        if tag=='a' and 'href' in a:
            self.links.append(a['href'])
        if tag=='code' and a.get('id','').startswith('cmd-'):
            self.block=a['id']; self.blocks[self.block]=''
    def handle_endtag(self,tag):
        if tag=='code': self.block=None
    def handle_data(self,data):
        if self.block:self.blocks[self.block]+=data

def run(kit, shell, chrome):
    path=(kit/'run-your-own.html').resolve()
    guide=Guide();guide.feed(path.read_text(encoding='utf-8'))
    local=[]
    for link in guide.links:
        target=urlsplit(link)
        if target.scheme:
            continue
        if target.path:
            assert (kit/unquote(target.path)).is_file(),link
        elif target.fragment:
            assert target.fragment in guide.ids,link
        local.append(link)
    script=next(v for v in guide.blocks.values() if v.startswith('py -3.12 operator/reconcile.py') and 'example' in v)
    extraction=next(v for v in guide.blocks.values() if v.startswith('Expand-Archive'))
    sample_config=next(v for v in guide.blocks.values() if v.startswith('{'))
    assert json.loads(sample_config)==json.loads((kit/'operator/example/config.json').read_text())
    if sys.platform!='win32':
        script=script.replace('py -3.12', "& '"+sys.executable.replace("'","''")+"'")
    with tempfile.TemporaryDirectory(prefix='operator-guide-') as temp:
        work=Path(temp)
        shutil.copyfile(kit/'reconciliation-starter.zip', work/'reconciliation-starter.zip')
        ps=work/'sample.ps1'
        ps.write_text("$ErrorActionPreference='Stop'\n"+extraction+'\n'+script+'\nexit $LASTEXITCODE\n', encoding='utf-8')
        cmd=[str(shell),'-NoLogo','-NoProfile','-NonInteractive','-File',str(ps)]
        proc=subprocess.run(cmd,cwd=work,capture_output=True,text=True)
        assert proc.returncode==0,(proc.stdout,proc.stderr)
        out=work/'reconciliation-lab/sample-results'
        for filename in ['summary.json','report.html','decision_groups.csv','applications.csv','field_changes.csv']:
            assert (out/filename).is_file(),filename
        assert 'A-003' in (out/'applications.csv').read_text(encoding='utf-8-sig')
        changes=list(csv.DictReader((out/'field_changes.csv').read_text(encoding='utf-8-sig').splitlines()))
        assert any('A-003' in str(x) and '16000' in str(x) and '20000' in str(x) for x in changes)
        counts=json.loads((out/'summary.json').read_text(encoding='utf-8'))['counts']
        expected={'matched':5,'baseline_only':1,'challenger_only':1,'decision_changed':2,'any_field_changed':3,'terms_only':1,'all_fields_stable':2,'baseline_rows':6,'challenger_rows':6}
        assert counts==expected,counts
        # A second run exercises the displayed own-files command with different source
        # headers, a composite key, an extra field and a caller-defined missing marker.
        lab=out.parent
        example=lab/'operator/example'
        for source,target,old_decision,new_decision in [('baseline.csv','before.csv','decision','original_status'),('challenger.csv','after.csv','new_decision','next_status')]:
            with (example/source).open(encoding='utf-8-sig',newline='') as stream:
                source_rows=list(csv.DictReader(stream))
            with (lab/target).open('w',encoding='utf-8',newline='') as stream:
                writer=csv.DictWriter(stream,fieldnames=['case','period',new_decision,'quantity','why','job','note'])
                writer.writeheader()
                for r in source_rows:
                    writer.writerow({'case':r['application_id'],'period':'2025-01',new_decision:r[old_decision],'quantity':r['amount'] or 'NA','why':r['reason'],'job':r['run_id'],'note':'A source annotation'})
        config={'keys':['case','period'],'decision':{'name':'disposition','baseline':'original_status','challenger':'next_status'},'fields':[{'name':'quantity','type':'decimal'},'why'],'amount_field':'quantity','reason_field':'why','null_values':['NA'],'exclude':['job']}
        (lab/'my-config.json').write_text(json.dumps(config),encoding='utf-8')
        own=next(v for v in guide.blocks.values() if v.startswith('py -3.12 operator/reconcile.py') and '--baseline ./before.csv' in v)
        if sys.platform!='win32':
            own=own.replace('py -3.12', "& '"+sys.executable.replace("'","''")+"'")
        ps.write_text("$ErrorActionPreference='Stop'\n"+own+'\nexit $LASTEXITCODE\n',encoding='utf-8')
        proc2=subprocess.run(cmd,cwd=lab,capture_output=True,text=True)
        assert proc2.returncode==0,(proc2.stdout,proc2.stderr)
        result=json.loads((lab/'my-results/summary.json').read_text(encoding='utf-8'))
        assert result['counts']==expected and result['sources']['baseline']['unconfigured_headers']==['note']
        widths=[]
        with sync_playwright() as p:
            browser=p.chromium.launch(executable_path=str(chrome) if chrome else None,args=['--no-sandbox'])
            for width,height in [(320,650),(390,844),(1440,960)]:
                c=browser.new_context(viewport={'width':width,'height':height},accept_downloads=True,offline=True)
                page=c.new_page();errors=[]
                page.on('pageerror', lambda err:errors.append(str(err)))
                page.goto(path.as_uri());cta=page.locator('#starter-download')
                # The detached guide can offer a fresh full download from the project site.
                # The portable starter remains a local sibling and must open offline.
                assert page.locator('#complete-kit-download').get_attribute('href') == 'https://andrew-goad.github.io/enterprise-reconciliation-reporting/CDS_Campaign_Reconciliation.zip'
                box=cta.bounding_box()
                assert box and box['y']+box['height']<=height,(width,box)
                assert page.evaluate('document.documentElement.scrollWidth <= innerWidth'),width
                link=page.locator('#sample-report-link')
                assert (kit/link.get_attribute('href')).is_file()
                link.click()
                assert page.title().strip() and 'Counteroffer' in page.locator('body').inner_text()
                page.go_back()
                with page.expect_download() as ev:
                    cta.click()
                download=ev.value
                downloaded=work/f'download-{width}.zip'
                download.save_as(downloaded)
                assert download.suggested_filename=='reconciliation-starter.zip'
                assert hashlib.sha256(downloaded.read_bytes()).digest()==hashlib.sha256((kit/'reconciliation-starter.zip').read_bytes()).digest()
                page.locator('summary',has_text='Contents').click()
                page.locator('#menu nav a[href="#your-files"]').click()
                assert page.url.endswith('#your-files') and not page.locator('#menu').evaluate('el=>el.open')
                b=page.locator('button[data-copy]').first
                b.click();page.wait_for_function("document.getElementById('status').textContent.length > 0",timeout=5000);assert b.inner_text() in ['Copied','Text selected']
                page.goto((out/'report.html').resolve().as_uri());assert page.title().strip()
                assert not errors,errors
                widths.append(width);c.close()
            browser.close()
        return {'local_links_resolve':len(local),'visible_download_and_offline_report_widths':widths,
                'operating_system':sys.platform,'powershell_sample_exit_code':proc.returncode,
                'powershell_windows_launcher_used':sys.platform=='win32',
                'custom_composite_key_run_matches_expected':True,'published_sample_matches_extracted_config':True,'unchanged_decision_amount_20000_to_16000_verified':True}

if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('kit', type=Path)
    parser.add_argument('--powershell',default=shutil.which('pwsh') or shutil.which('powershell'))
    parser.add_argument('--chromium',type=Path)
    parser.add_argument('--output',type=Path)
    args=parser.parse_args()
    if not args.powershell: parser.error('Pass --powershell PATH_TO_POWERSHELL')
    result=json.dumps(run(args.kit,args.powershell,args.chromium),indent=2)
    if args.output:args.output.write_text(result+'\n',encoding='utf-8')
    print(result)
