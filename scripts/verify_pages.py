"""Check a built Pages directory and walk its principal routes under a repository URL prefix.

Dependencies: playwright (Chromium), pypdf. Use the browser supplied to --chromium
or install the Playwright browser with python -m playwright install chromium.
A temporary loopback server serves the candidate under the repository prefix.
"""
import argparse
import hashlib
import json
import mimetypes
import threading
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import unquote,urljoin,urlsplit,parse_qs

from playwright.sync_api import sync_playwright
from pypdf import PdfReader

BASE='https://andrew-goad.github.io/enterprise-reconciliation-reporting/'
DOWNLOADS=('CDS_Campaign_Reconciliation.zip','reconciliation-starter.zip','native-sas-review.zip')
def check(condition,message):
    if not condition: raise ValueError(str(message))

class Links(HTMLParser):
    def __init__(self):
        super().__init__();self.references=[];self.ids=set()
    def handle_starttag(self,tag,attributes):
        a=dict(attributes)
        if 'id' in a:self.ids.add(a['id'])
        for key in ('href','src'):
            if a.get(key): self.references.append(a[key])

def local_path(base,url,root):
    parsed=urlsplit(url)
    if not parsed.path.startswith(urlsplit(base).path): raise ValueError(f'Escaped repository prefix: {url}')
    relative=unquote(parsed.path.removeprefix(urlsplit(base).path))
    file=(root/(relative or 'index.html')).resolve()
    check(root in file.parents and file.is_file(),f'Missing Pages target: {url}')
    return file

def static_test(root):
    html={p:Links() for p in root.rglob('*.html')}
    for p,links in html.items():links.feed(p.read_text(encoding="utf-8"))
    local=0; external=set()
    for p,links in html.items():
        origin=BASE+p.relative_to(root).as_posix()
        for href in links.references:
            url=urljoin(origin,href)
            if not url.startswith(BASE):
                external.add(url);continue
            path=local_path(BASE,url,root);local+=1
            fragment=urlsplit(url).fragment
            if fragment and path in html and '=' not in fragment:
                check(unquote(fragment) in html[path].ids,(p.name,href))
    links=[str(annot.get_object()['/A']['/URI']) for page in PdfReader(root/'CDS_Campaign_Scorecard.pdf').pages
           for annot in page.get('/Annots',[]) if annot.get_object().get('/A',{}).get('/URI')]
    for url in links:
        check(url.startswith(BASE),url);local_path(BASE,url,root)
    check(len(links)==len(set(links))==30,'PDF destinations')
    cutoffs = [urlsplit(url).fragment for url in links if 'filter=borderline' in url and '&app=' in url]
    expected_cutoff_apps = {'APP-00010877', 'APP-00007635'}
    check(len(cutoffs) == len(expected_cutoff_apps) and
          {parse_qs(fragment).get('app', [''])[0] for fragment in cutoffs} == expected_cutoff_apps,
          'PDF cutoff examples')
    def sha(p):return hashlib.sha256(p.read_bytes()).hexdigest()
    manifest={}
    for line in (root/'SHA256SUMS.txt').read_text(encoding='utf-8').splitlines():
        digest,name=line.split('  ',1)
        check(name not in manifest and Path(name).name==name,'Ambiguous download path')
        check(sha(root/name)==digest,('Release digest mismatch',name))
        manifest[name]=digest
    check(set(DOWNLOADS)|{'CDS_Campaign_Scorecard.pdf'}<=set(manifest),'Published checksums missing a download')
    files=sorted((p for p in root.rglob('*') if p.is_file()),key=lambda p:p.relative_to(root).as_posix())
    for p in files:
        if p.suffix.lower() in {'.md','.html','.js','.json','.csv','.pdf'}:
            check(b'.chatgpt.site' not in p.read_bytes(),f'Private domain in {p.name}')
    tree_hash=hashlib.sha256(''.join(f'{sha(p)}  {p.relative_to(root).as_posix()}\n' for p in files).encode()).hexdigest()
    return {'files':len(files),'tree_sha256_over_sorted_sha256sums':tree_hash,'pages_checked':len(html),'release_downloads_rehashed':manifest,'static_local_refs':local,'external_refs_listed_only':sorted(external),'pdf_destinations':len(links),'private_reference_search':'passed for uncompressed HTML, Markdown, JavaScript, JSON, CSV, PDF'}

@contextmanager
def local_host(root):
    prefix=urlsplit(BASE).path
    class Local(BaseHTTPRequestHandler):
        def do_GET(self):
            try:
                file=local_path(BASE,BASE.split(prefix)[0]+self.path,root)
            except ValueError:
                self.send_error(404);return
            self.send_response(200)
            self.send_header('Content-Type',mimetypes.guess_type(str(file))[0] or 'application/octet-stream')
            self.send_header('Content-Length',str(file.stat().st_size))
            if file.suffix=='.zip': self.send_header('Content-Disposition',f'attachment; filename="{file.name}"')
            self.end_headers();self.wfile.write(file.read_bytes())
        def log_message(self,format,*args): pass
    server=ThreadingHTTPServer(('127.0.0.1',0),Local)
    thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
    try:yield f'http://127.0.0.1:{server.server_address[1]}{prefix}'
    finally:server.shutdown();server.server_close();thread.join()

def walkthrough(root,chromium=None):
    runs=[]
    with local_host(root) as origin,sync_playwright() as p:
        br=p.chromium.launch(executable_path=str(chromium) if chromium else None,args=['--no-sandbox'])
        version=br.version
        for width,height in ((320,650),(390,844),(1440,960)):
            ctx=br.new_context(viewport={'width':width,'height':height},accept_downloads=True)
            page=ctx.new_page(); page.set_default_timeout(10000)
            errors=[];requests=set();refused=[];downloaded={}
            page.on('pageerror',lambda err:errors.append(str(err)))
            def record(req):
                if req.url.startswith(origin): requests.add(urlsplit(req.url).path)
                else: refused.append(req.url)
            page.on('request',record)
            def mygoto(url):
                page.goto(urljoin(origin,url),wait_until='load');nowide()
            def nowide():
                check(page.evaluate('document.documentElement.scrollWidth<=innerWidth'),(width,page.url,'overflow'))
            mygoto('');page.locator('#list button').first.wait_for()
            check(page.locator('#group').input_value()=='CG02' and page.locator('#group option').count()==20,'Default case and 20 pairs')
            matched = page.locator(".opening-match")
            rows = matched.locator("tbody tr").all_inner_texts()
            check([row.split() for row in rows] == [["Baseline","Counteroffer","$20,000"],["Challenger","Counteroffer","$16,000"]], "A-003 matched rows")
            matched.get_by_role("link").click()
            pair = page.locator("#pair-2")
            check(urlsplit(page.url).fragment == "pair-2" and "A-003" in pair.text_content(), "Opening case goes to the matching report rows")
            drill = pair.locator("details").filter(has=page.locator("summary", has_text="Inspect a changed record"))
            check("A-003" in drill.locator("summary").inner_text(), "Changed-record drill identifies A-003")
            drill.locator("summary").click()
            amount_cells = drill.locator("tr").filter(has=page.get_by_role("rowheader", name="amount", exact=True)).locator("td")
            check(amount_cells.all_inner_texts() == ["20000", "16000"], "A-003 drill shows both amounts behind the decrease")
            mygoto("index.html")
            page.locator("#list button").first.wait_for()
            cta=page.locator('.run-cta')
            bounds=cta.bounding_box();check(bounds and bounds['y']+bounds['height']<=height,'Run CTA not in first screen')
            cta.click();check(urlsplit(page.url).path.endswith('/run-your-own.html'),'Run guide URL');nowide()
            checksum_link=page.locator('a[href="SHA256SUMS.txt"]')
            check(checksum_link.count()==1,'Hosted checksum link missing')
            manifest_response=ctx.request.get(urljoin(origin,'SHA256SUMS.txt'))
            check(manifest_response.ok and manifest_response.body()==(root/'SHA256SUMS.txt').read_bytes(),'Checksum file bytes')
            native=page.locator('#native-sas')
            check('licensed SAS' in native.inner_text() and 'still pending' in native.inner_text(),'Native qualification label')
            for name in DOWNLOADS:
                with page.expect_download() as item: page.locator(f'a[href="{name}"]').first.click()
                d=item.value
                check(d.failure() is None and d.suggested_filename==name,('Download failed',name,d.failure(),d.suggested_filename))
                got=hashlib.sha256(d.path().read_bytes()).hexdigest()
                check(got==hashlib.sha256((root/name).read_bytes()).hexdigest(),name);downloaded[name]=got
            page.locator('#sample-report-link').click();check('/sample-report/report.html' in page.url and 'A-003' in page.locator('body').inner_text(),'Sample report');nowide()
            mygoto('index.html');page.locator('#list button').first.wait_for()
            page.locator('#growth-transition').click()
            check('1,410' in page.locator('#cell-scope').inner_text() and '989' in page.locator('#cell-policy-head').inner_text(),'Decision group')
            page.locator('#app-id').fill('636');page.locator('#app-id').press('Enter')
            page.wait_for_function("document.querySelector('#rec-id').textContent==='APP-00000636'")
            check('APP-00000636' in page.url and 'modeled default-risk limits' in page.locator('#ranking-policy-test').text_content(),'Keyed application and why')
            mygoto('campaign-insights.html');check(page.locator('details[id^="family-"]').count()==7,'Strategy families')
            family=page.locator('#family-2');
            if not family.evaluate('e=>e.open'): family.locator('summary').first.click()
            check(family.evaluate('e=>e.open'),'Family evidence')
            mygoto('documentation.html');check(all(page.locator(f'a[href="{name}"]').count() for name in ('CHANGELOG.md','VALIDATION.md','BUSINESS_REQUIREMENTS.md')),'Documentation')
            mygoto('index.html');page.locator('#list button').first.wait_for()
            page.locator('#release-link a').click();check('/comparison-preview.html' in page.url,'Source version link')
            check(page.locator('#release-heading').is_visible() and page.locator('#measure').count(),'Version-control comparison')
            page.locator('#wrong-version summary').click();checks=page.locator('#wrong-version').inner_text()
            check('54,006' in checks and '550,000' in checks,'Incorrect-version control');nowide()
            mygoto('campaign.html#group=CG06');page.wait_for_function("document.querySelector('#group').value==='CG06'")
            check('2,219' in page.locator('#story-heading').inner_text(),'CG06 proof')
            mygoto('index.html');page.locator('#list button').first.wait_for()
            page.locator('#border-entry').click()
            page.wait_for_function("document.querySelector('#list-summary').textContent.includes('15,341 matching')")
            check(page.evaluate("document.activeElement.id==='applications'"),'Cutoff link must focus the existing explorer')
            nowide()
            for label,app,proof in (
                ('Approve · just cleared','APP-00029058','0.0005 percentage points'),
                ('Counteroffer','APP-00036598','full request'),
                ('Manual review','APP-00037795','one-rule test'),
                ('Decline · just over','APP-00010877','60.02%'),('Decline · exact cutoff','APP-00010660','$13,500'),
                ('Decline · hard stop','APP-00007635','hard-stop')):
                page.get_by_role('button',name=label,exact=True).click()
                page.wait_for_function("id=>document.querySelector('#rec-id').textContent===id",arg=app)
                check(proof in page.locator('#border-test').inner_text(),app+' controlled explanation')
                check(page.locator('#border-record-summary').inner_text().startswith(app+' meets'),app+' must belong to the selected cohort')
                nowide()
            page.locator('#border-nearest summary').click()
            check('60.01%' in page.locator('#border-neighbor-list').inner_text(),'Nearest observed DTI')
            page.locator('#border-nearest summary').click()
            page.locator('#border-scope-choice').select_option('cleared')
            page.wait_for_function("document.querySelector('#list-summary').textContent.includes('No applications')")
            check(page.locator('#record').is_hidden(),'An empty cohort must clear the record')
            mygoto('campaign.html#group=CG02&filter=borderline&scope=cleared')
            page.wait_for_function("document.querySelector('#list-summary').textContent.includes('of 14 matching')")
            page.locator('#next').click()
            page.wait_for_function("document.querySelector('#list-summary').textContent.includes('9–14 of 14')")
            page.reload()
            page.wait_for_function("document.querySelector('#list-summary').textContent.includes('9–14 of 14')")
            page.locator('#filter').select_option('all')
            page.wait_for_function("document.querySelector('#list-summary').textContent.includes('50,000 matching')")
            check(page.locator('#border-controls').is_hidden() and page.locator('#border-record').is_hidden(),'Normal explorer restored')
            check(not errors and not refused,(errors,refused))
            runs.append({'width':width,'height':height,'initial_pair':'CG02','pairs':20,'in_band_CG02':15341,'cleared_CG02':14,'worked_cutoff_decisions':6,'counteroffer_to_approval':1410,'searched_application':'APP-00000636','CG06_review_to_decline':2219,'strategy_families':7,'sample_record':'A-003','correct_module_handoff_field_checks':550000,'requested_site_files':len(requests),'downloads':downloaded,'page_errors':errors,'off_origin_requests':refused})
            ctx.close()
        detached=br.new_context(offline=True,accept_downloads=True)
        page=detached.new_page()
        page.goto((root/'run-your-own.html').as_uri(),wait_until='load')
        actual=page.locator('#complete-kit-download').evaluate('e=>e.href')
        check(actual==(root/'CDS_Campaign_Reconciliation.zip').as_uri(),'Local site guide must use its bundled release ZIP')
        with page.expect_download() as item: page.locator('#complete-kit-download').click()
        file_download=item.value
        check(file_download.failure() is None and hashlib.sha256(file_download.path().read_bytes()).digest()==hashlib.sha256((root/'CDS_Campaign_Reconciliation.zip').read_bytes()).digest(),'file:// site download differs')
        detached.close()
        br.close()
    return {'browser':version,'tested_origin':'GitHub Pages project prefix served over a temporary loopback HTTP server','walkthroughs':runs,'offline_site_guide_full_zip_download':'verified byte for byte'}


if __name__=='__main__':
    cli=argparse.ArgumentParser(description=__doc__);cli.add_argument('site',type=Path);cli.add_argument('--chromium',type=Path);cli.add_argument('--receipt',required=True,type=Path)
    a=cli.parse_args();root=a.site.resolve();r=static_test(root);r.update(walkthrough(root,a.chromium));a.receipt.write_text(json.dumps(r,indent=2)+'\n',encoding='utf-8')
    print(f"{r['files']} files; {r['pages_checked']} pages; {len(r['walkthroughs'])} browser viewports")
