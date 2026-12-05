"""Assemble the zero-build Pages artifact from the campaign and its sealed downloads.

python release/build_release.py --repo . --output ../review-release-assets
python scripts/build_pages.py --campaign campaign --assets ../review-release-assets --output ../site-rebuilt
Use a new or empty output directory. The archive bytes come from the release build.
"""
import argparse
import hashlib
import re
from pathlib import Path
import shutil
import tempfile
from portfolio_shell import PRIMARY_PAGES, apply_enterprise_shell

SURFACE = """
evidence-provenance.html reconciliation-story.css portfolio-shell.css enterprise-shell.css CG02_mortgage.csv
operator/example/baseline.csv operator/example/challenger.csv operator/example/config.json
reproduction/audit/scenario_settings.json reproduction/audit/SCENARIO_SETTINGS.md
AUDIT_METHOD.md BUSINESS_REQUIREMENTS.md CAMPAIGN_FINDINGS.md CAMPAIGN_STORIES.md
CHANGELOG.md Campaign_Insights.csv Campaign_Scorecard.csv Decision_Group_Scorecard.csv
INPUT_SCOPE.md RUN_PROCEDURES.md START_HERE.md VALIDATION.md
campaign-insights.html campaign.html comparison-preview.html documentation.html drill.js index.html
policy_mechanisms.js policy_mechanisms.json run-your-own.html reconciliation-preview.png
operator/OPERATOR.md reproduction/native/NATIVE_SAS.md LICENSE
reproduction/all_policy_drivers.json reproduction/audit/GATE_RECOVERY.md
reproduction/audit/cds_rounding_quality.json reproduction/audit/audit_cds_rounding.py
reproduction/audit/application_policy_validation.json reproduction/audit/gate_recovery_full_native.json
reproduction/audit/gate_recovery_native.json reproduction/audit/gate_recovery_original_controls.json
reproduction/audit/guardrail_id_comparison.json reproduction/audit/native_policy_label_validation.json
reproduction/audit/policy_mechanisms_validation.json reproduction/campaign_insights.json
reproduction/campaign_insights_validation.json reproduction/cg02_drivers.json
reproduction/driver_coverage_validation.json reproduction/offer_economics.json reproduction/residual_policy.json
RELEASE_SCOPE.md CUTOFF_CASES.md borderline.js borderline-data.js borderline-narratives.js borderline-narrative-data.js
reproduction/cutoff_cases.json reproduction/borderline_membership.json reproduction/CUTOFF_METHOD.md reproduction/cutoff_validation/QA_README.md reproduction/cutoff_validation/SQL_RULES.md reproduction/cutoff_validation/cg02_risk_limit_swap.json
reproduction/cutoff_validation/NARRATIVE_REVIEW.md reproduction/cutoff_validation/borderline_narrative_validation.json
""".split()
DOWNLOADS = ('CDS_Campaign_Reconciliation.zip','CDS_Campaign_Scorecard.pdf','reconciliation-starter.zip','native-sas-review.zip','Borderline_Narrative_Scorecard.csv','SHA256SUMS.txt')


def defer_home_evidence(html, staging):
    """Give hosted visitors the opening example while the full explorer downloads."""
    payload = re.search(r'<script id="saved" type="application/json">(.*?)</script>', html, re.S)
    if not payload:
        raise ValueError("Missing embedded campaign evidence")
    data = payload.group(1)
    version = hashlib.sha256(data.encode("utf-8")).hexdigest()[:12]
    data_file = f"campaign-evidence-{version}.js"
    (staging / data_file).write_text("window.reconciliationEvidence=" + data + ";", encoding="utf-8", newline="\n")
    html = html[:payload.start()] + f'<script defer src="{data_file}"></script>' + html[payload.end():]
    policy = (staging / "policy_mechanisms.js").read_text(encoding="utf-8").strip()
    scripts = list(re.finditer(r"<script>(.*?)</script>", html, re.S))
    if len(scripts) != 2 or scripts[0].group(1).strip() != policy:
        raise ValueError("Unexpected explorer scripts in the campaign source")
    main = scripts[1].group(1)
    read = 'JSON.parse(document.querySelector("#saved").textContent)'
    if main.count(read) != 1:
        raise ValueError("Expected one embedded evidence reader")
    main = main.replace(read, "window.reconciliationEvidence")
    status = 'document.getElementById("campaign-load-status")'
    body = ('"use strict";\nif (!window.reconciliationEvidence) {\n'
            + status + '.firstChild.textContent = "Campaign data could not load. ";\n'
            + 'const retry = document.getElementById("retry-campaign");\n'
            + 'retry.hidden = false; retry.addEventListener("click", () => location.reload());\n'
            + '} else {\n' + main + '\n' + status + '.hidden = true;\n}\n')
    entry = f"campaign-entrance-{hashlib.sha256(body.encode('utf-8')).hexdigest()[:12]}.js"
    (staging / entry).write_text(body, encoding="utf-8", newline="\n")
    html = html.replace(scripts[0].group(0), '<script src="policy_mechanisms.js"></script>')
    html = html.replace(scripts[1].group(0), f'<script src="{entry}"></script>').replace('<script src=', '<script defer src=')
    selector = '<select id="group"></select>'
    if html.count(selector) != 1:
        raise ValueError("Expected one study selector")
    message = ('<p id="campaign-load-status" role="status">Loading campaign data. '
               '<button type="button" id="retry-campaign" hidden>Retry</button> <a href="CDS_Campaign_Reconciliation.zip">Open the offline kit</a>.</p>')
    return html.replace(selector, selector + message)


def assemble(campaign,assets,output):
    campaign,assets,output=(path.resolve() for path in (campaign,assets,output))
    if any(output==source or output in source.parents or source in output.parents for source in (campaign,assets)):
        raise ValueError('Output directory must be separate from both inputs')
    if output.exists() and (not output.is_dir() or any(output.iterdir())):
        raise ValueError(f'Output directory must be empty or new: {output}')
    items={name:campaign/name for name in SURFACE}
    for folder in ('drill-data','sample-report','verified-sample'):
        base=campaign/folder
        if not base.is_dir(): raise FileNotFoundError(base)
        items.update({path.relative_to(campaign).as_posix():path for path in base.rglob('*') if path.is_file()})
    items.update({name:assets/name for name in DOWNLOADS})
    output.parent.mkdir(parents=True,exist_ok=True)
    with tempfile.TemporaryDirectory(dir=output.parent) as tmp:
        staging=Path(tmp)/'site'; staging.mkdir()
        for name,source in sorted(items.items()):
            if source.is_symlink() or not source.is_file(): raise FileNotFoundError(source)
            destination=staging/name; destination.parent.mkdir(parents=True,exist_ok=True)
            shutil.copyfile(source,destination)
        # The outer distribution's own hash belongs beside the ZIP. Only the
        # hosted guide can offer this independent download as a sibling.
        guide=staging/'run-your-own.html'
        text=guide.read_text(encoding='utf-8')
        anchor='id="complete-kit-download"'
        whole_kit='CDS_Campaign_Reconciliation.zip'
        full_url='https://andrew-goad.github.io/enterprise-reconciliation-reporting/'+whole_kit
        portable_link=f'{anchor} href="{full_url}"'
        if text.count(portable_link)!=1: raise ValueError('Expected the detached guide to link to the full distribution')
        text=text.replace(portable_link,f'{anchor} href="{whole_kit}"')
        pos=text.index('</a>',text.index(anchor))+len('</a>')
        # The published guide must have the same bytes on Windows and POSIX.
        guide.write_text(text[:pos]+' · <a href="SHA256SUMS.txt">Verify downloads (SHA-256)</a>'+text[pos:],
                         encoding='utf-8',newline='\n')
        # This page also works inside the extracted complete kit; hosted readers
        # download the exact sibling archive included in the Pages artifact.
        evidence = staging / 'evidence-provenance.html'
        evidence.write_text(evidence.read_text(encoding='utf-8').replace(
            'href="https://andrew-goad.github.io/enterprise-reconciliation-reporting/CDS_Campaign_Reconciliation.zip" id="evidence-complete-kit"',
            'href="CDS_Campaign_Reconciliation.zip" id="evidence-complete-kit"'), encoding='utf-8', newline='\n')
        # Link the hosted introduction back to the study that supplied the decisions.
        home=staging/'index.html'
        intro='This worked example applies the reconciliation tool to synthetic credit applications.'
        source='The synthetic applications and policy decisions come from the <a id="cds-comparison" href="https://andrew-goad.github.io/credit_decisioning_strategy/#CG02">Credit Decisioning Strategy Simulator</a>.'
        text=home.read_text(encoding='utf-8')
        render_group = 'function showPortfolio(){const g=group(),n=story();'
        if text.count(render_group) != 1:
            raise ValueError('Expected one active comparison renderer in the hosted exhibit')
        text = text.replace(render_group, render_group + '\n document.getElementById("cds-comparison").hash=g.id;')
        if text.count(intro)!=1: raise ValueError('Expected one CDS showcase introduction')
        footer='<footer class="frame footer">Andrew Goad · Enterprise reconciliation tool</footer>'
        if text.count(footer)!=1: raise ValueError('Expected one project footer')
        history='<a href="https://github.com/andrew-goad/enterprise-reconciliation-reporting/blob/main/docs/AI_COLLABORATION_HISTORY.md">Development history</a>'
        text=text.replace(intro,source).replace(footer,footer.removesuffix('</footer>')+' · '+history+'</footer>')
        hub = '<a href="https://andrew-goad.github.io/">All six projects</a>'
        text = text.replace(history + '</footer>', history + ' · ' + hub + '</footer>')
        start = '<table class="matrix" id="matrix">'
        end = '<p class="small"><a id="group-csv"'
        if text.count(start) != 1 or text.count(end) != 1:
            raise ValueError('Expected the decision matrix and its group download')
        text = text.replace(start, '<div class="transition-workspace">' + start)
        text = text.replace(end, '</div>' + end)
        layout = (Path(__file__).with_name('hosted-workspace.css')).read_text(encoding='utf-8')
        text = text.replace('</head>', '<style>' + layout + '</style></head>')
        # The homepage and bookmarked campaign route use the same controls and deep-link handler.
        hosted_explorer = defer_home_evidence(text, staging)
        for route in ('index.html', 'campaign.html'):
            (staging / route).write_text(hosted_explorer, encoding='utf-8', newline='\n')
        # Hosted author navigation leads to the portfolio; kit navigation stays local.
        portfolio = "https://andrew-goad.github.io/"
        for name, original in {
            "index.html": '<a href="#opening" class="brand" data-jump="opening">',
            "campaign.html": '<a href="#opening" class="brand" data-jump="opening">',
            "run-your-own.html": '<a class="brand" href="index.html">',
            "documentation.html": '<a class="brand" href="index.html">',
            "campaign-insights.html": '<a class="brand" href="index.html">',
            "comparison-preview.html": '<a class="brand" href="#release">',
        }.items():
            page = staging / name
            html = page.read_text(encoding="utf-8")
            if html.count(original) != 1:
                raise ValueError(f"Expected one linked author in {name}")
            html = html.replace(original, f'<a class="brand" href="{portfolio}">')
            if name in ("index.html", "campaign.html"):
                menu = '<nav aria-label="Page sections">'
                html = html.replace(menu, menu + '<a href="#opening" data-jump="opening">Tool overview</a>')
            page.write_text(html, encoding="utf-8", newline="\n")
        # Shared presentation is a hosted transform. The sealed offline reading
        # and generated portable reports retain their original identities.
        for name in PRIMARY_PAGES:
            page = staging / name
            page.write_text(apply_enterprise_shell(page.read_text(encoding='utf-8'), name),
                            encoding='utf-8', newline='\n')
        (staging/'.nojekyll').touch()
        if output.exists(): output.rmdir()
        staging.rename(output)
    return sum(path.is_file() for path in output.rglob("*"))

if __name__=='__main__':
    cli=argparse.ArgumentParser(description=__doc__)
    for name in ('campaign','assets','output'): cli.add_argument('--'+name,required=True,type=Path)
    args=cli.parse_args();print(f'{assemble(args.campaign,args.assets,args.output)} files assembled at {args.output}')
