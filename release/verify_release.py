"""Check all release assets, manifests, included ZIP copies and public link destinations.

python release/verify_release.py ../enterprise-reconciliation-assets --repo . --site site --output ../release-identity.json
Run on the prepared tracked sources and a newly built Pages folder, or omit both optional comparisons.
"""
import argparse
import hashlib
import io
import json
from pathlib import Path, PurePosixPath
import re
import subprocess
import sys
import tempfile
import zipfile

NATIVE="native-sas-review.zip"
STARTER="reconciliation-starter.zip"
CAMPAIGN="CDS_Campaign_Reconciliation.zip"
PDF="CDS_Campaign_Scorecard.pdf"
CSV="Campaign_Insights.csv"
CUTOFF_CSV="Borderline_Narrative_Scorecard.csv"
ARTIFACTS={CAMPAIGN,NATIVE,STARTER,PDF,CSV,CUTOFF_CSV}
SHA="SHA256SUMS.txt"
STARTER_SHA="STARTER_SHA256SUMS.txt"
QUALITY_CHECK = "reproduction/verify_engine_quality.py"
# The independent editorial audit approved these complete files for v1.1.0.
# A change to either file requires a new editorial review. Release builders
# regenerate package manifests and must never generate these approval values.
APPROVED_READING_SHA256 = {
    "campaign-insights.html": "12ea2869fe06227d75818d8a0987277e387fffca069eed014a239fe79fe1a035",
    "CAMPAIGN_FINDINGS.md": "1449bd4f85af06f59fa8e61565886c55417a76ee83fc7e83fd4ddacfbc6996c8",
}
QUALITY_COPIES = tuple(APPROVED_READING_SHA256)

def require(ok,reason):
    if not ok:raise ValueError(reason)

def digest(data):
    return hashlib.sha256(data).hexdigest()

def site_inventory(root):
    """Include every published file, including .nojekyll and the rewritten guide."""
    require(root.is_dir() and not root.is_symlink(), f"Expected a Pages directory: {root}")
    result = {}
    for path in root.rglob("*"):
        name = path.relative_to(root).as_posix()
        require(not path.is_symlink(), f"Unexpected link in Pages: {name}")
        if path.is_dir():
            continue
        require(path.is_file(), f"Unexpected non-file in Pages: {name}")
        result[name] = digest(path.read_bytes())
    return result

def verify_pages_tree(repo, assets, site):
    with tempfile.TemporaryDirectory() as tmp:
        assembled = Path(tmp) / "site"
        subprocess.run([sys.executable, "-B", str(repo / "scripts/build_pages.py"),
                        "--campaign", str(repo / "campaign"), "--assets", str(assets),
                        "--output", str(assembled)], capture_output=True, text=True, check=True)
        expected = site_inventory(assembled)
    # The artifact a visitor opens and the tracked Pages snapshot must both
    # reproduce from the campaign and sealed downloads.
    for root in dict.fromkeys([(repo / "site").resolve(), site.resolve()]):
        actual = site_inventory(root)
        differences = sorted(name for name in actual.keys() | expected.keys()
                             if actual.get(name) != expected.get(name))
        require(not differences, f"Pages tree differs at {root}: {', '.join(differences)}")
    manifest = "".join(f"{expected[name]}  {name}\n" for name in sorted(expected))
    return {"files": len(expected), "sha256": digest(manifest.encode("utf-8"))}

def verify_hosted_pages_from_kit(full, assets, site, repo=None):
    """Verify the complete hosted transform of the sealed self-contained kit.

    The hosted campaign externalizes the large embedded JSON and scripts and
    adapts navigation. Raw HTML equality would reject the intended builder
    output. Reassemble every published path from the sealed kit, then compare
    all paths and hashes, including those externalized files and downloads.
    """
    builder = (repo if repo else Path(__file__).resolve().parents[1]) / "scripts/build_pages.py"
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        # verify_downloaded_quality has already validated portable member paths.
        kit = root / "kit"
        full.extractall(kit)
        assembled = root / "site"
        subprocess.run([sys.executable, "-B", str(builder), "--campaign", str(kit),
                        "--assets", str(assets.resolve()), "--output", str(assembled)],
                       capture_output=True, text=True, check=True)
        expected = site_inventory(assembled)
    roots = [site.resolve()]
    if repo:
        roots.append((repo / "site").resolve())
    for root in dict.fromkeys(roots):
        actual = site_inventory(root)
        differences = sorted(name for name in actual.keys() | expected.keys()
                             if actual.get(name) != expected.get(name))
        require(not differences, f"Hosted Pages differs from sealed-kit build at {root}: {', '.join(differences)}")
    manifest = "".join(f"{expected[name]}  {name}\n" for name in sorted(expected))
    return {"files": len(expected), "sha256": digest(manifest.encode("utf-8")),
            "campaign_html_sha256": expected["campaign.html"],
            "approved_hosted_html_sha256": {name: expected[name] for name in QUALITY_COPIES if name.endswith('.html')},
            "source": "complete sealed offline kit and sealed release assets",
            "builder_sha256": digest(builder.read_bytes()),
            "builder_support_sha256": {"portfolio_shell.py": digest(builder.with_name('portfolio_shell.py').read_bytes())}}

def parse_digests(raw):
    result={}
    for line in raw.decode("utf-8").splitlines():
        checksum,sep,relative=line.partition("  ")
        path=PurePosixPath(relative)
        require(sep and re.fullmatch('[0-9a-f]{64}',checksum) and relative and
                not path.is_absolute() and '..' not in path.parts and '\\' not in relative and
                relative not in result,"Invalid or duplicate checksum entry")
        result[relative]=checksum
    return result

def verify_zip(raw,manifest):
    with zipfile.ZipFile(io.BytesIO(raw)) as z:
        require(z.testzip() is None,"Invalid archive CRC")
        names=z.namelist()
        require(len(names)==len(set(n.casefold() for n in names)),"Duplicate or Windows-ambiguous member")
        checks=parse_digests(z.read(manifest))
        require(set(checks)|{manifest}==set(names),"Unlisted or missing archive members")
        for name,expected in checks.items():
            data=z.read(name)
            require(digest(data)==expected,f"Hash mismatch in {name}")
            if name.endswith(('.js','.md','.html','.py','.json','.csv','.cjs','.sas')):
                require(b'.chatgpt.site' not in data and b'chatgpt.com/library?' not in data,f"Owner-only link in {name}")
    return checks

def verify_downloaded_quality(full):
    """Run this release's checker against the exhibit and evidence a reader extracts."""
    # Identical repository, site and ZIP copies can repeat the same wrong claim.
    # Read member bytes from the download even in an assets-only verification.
    verified_readings = {name: digest(full.read(name)) for name in QUALITY_COPIES}
    mismatches = [name for name, expected in APPROVED_READING_SHA256.items()
                  if verified_readings[name] != expected]
    require(not mismatches,
            "Downloaded decision-quality exhibit failed: files differ from the independently approved "
            f"v1.1.0 edition: {', '.join(mismatches)}. Restore the approved files or obtain editorial review.")
    checker = Path(__file__).resolve().parents[1] / "campaign" / QUALITY_CHECK
    source = checker.read_bytes()
    require(full.read(QUALITY_CHECK) == source, "Downloaded decision-quality verifier differs from release source")
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        # ZIP inventory and digests were checked above. Require ordinary portable
        # member paths as well, before extracting anything from the download.
        for name in full.namelist():
            path = PurePosixPath(name)
            require(path.as_posix() == name and not path.is_absolute() and '..' not in path.parts
                    and not re.search(r'[<>:"|?*\\\x00-\x1f]', name)
                    and not any(part.endswith((" ", ".")) for part in path.parts),
                    f"Unsafe archive member: {name}")
        full.extractall(root)
        result = subprocess.run([sys.executable, "-I", "-B", str(checker), str(root)],
                                cwd=checker.parent, capture_output=True, text=True)
    require(result.returncode == 0, f"Downloaded decision-quality exhibit failed:\n{result.stderr.strip()}")
    receipt = json.loads(result.stdout)
    require(receipt["result"] == "pass" and set(receipt["application_links"]) == {"HTML", "Markdown"},
            "Downloaded decision-quality check did not cover both reading copies")
    return {"archive": CAMPAIGN, "reading_copies": list(QUALITY_COPIES), "verifier_sha256": digest(source),
            "approved_reading_sha256": verified_readings,
            "rejected_display_mutations": len(receipt["rejected_display_mutations"]), "result": "pass"}

def check_release(assets,repo=None,site=None):
    blob={name:(assets/name).read_bytes() for name in ARTIFACTS}
    expected=parse_digests((assets/SHA).read_bytes())
    require(set(expected)==ARTIFACTS and {p.name for p in assets.iterdir()}==ARTIFACTS|{SHA},"Release inventory disagreement")
    require(expected=={name:digest(data) for name,data in blob.items()},"Top-level release digest mismatch")
    loose=[(CAMPAIGN,SHA),(STARTER,STARTER_SHA),(NATIVE,SHA)]
    inventories={name:verify_zip(blob[name],manifest) for name,manifest in loose}
    licenses = {checks.get("LICENSE") for checks in inventories.values()}
    require(None not in licenses and len(licenses) == 1, "Missing or inconsistent archive license")
    if repo:
        require(licenses == {digest((repo / "LICENSE").read_bytes())}, "Release license differs from project license")
    with zipfile.ZipFile(io.BytesIO(blob[CAMPAIGN])) as full:
        for filename in (NATIVE,STARTER,PDF,CSV,CUTOFF_CSV):
            require(full.read(filename)==blob[filename],f"Nested release copy differs: {filename}")
        require(CAMPAIGN not in full.namelist(),"Recursive release archive")
        decision_quality = verify_downloaded_quality(full)
        complete_site = verify_hosted_pages_from_kit(full, assets, site, repo) if site else None
        cutoff_files = ('campaign.html', 'CUTOFF_CASES.md', 'reproduction/cutoff_cases.json', 'reproduction/borderline_membership.json')
        require(set(cutoff_files) <= set(full.namelist()), "Missing cutoff exhibit or underlying evidence")
        if site:
            for filename in cutoff_files:
                if filename == 'campaign.html':
                    require(digest((site/filename).read_bytes()) == complete_site['campaign_html_sha256'],
                            "Published campaign differs from the verified hosted transform")
                else:
                    require((site/filename).read_bytes() == full.read(filename), f"Published cutoff exhibit differs: {filename}")
            for filename in QUALITY_COPIES:
                if filename.endswith('.html'):
                    # The independently approved offline reading remains exact;
                    # hosted navigation is qualified by the complete transform.
                    require(digest((site/filename).read_bytes()) == complete_site['approved_hosted_html_sha256'][filename],
                            f"Published decision-quality exhibit differs from hosted transform: {filename}")
                else:
                    require((site/filename).read_bytes() == full.read(filename), f"Published decision-quality exhibit differs: {filename}")
        if repo:
            root=repo/'campaign'
            tracked_names={p.relative_to(root).as_posix() for p in root.rglob('*') if p.is_file() and
                           '__pycache__' not in p.relative_to(root).parts and p.suffix not in {'.pyc','.pyo'}}
            require(tracked_names==set(full.namelist()),'Candidate campaign inventory differs from the sealed archive')
            for filename in full.namelist():
                require((root/filename).is_file() and (root/filename).read_bytes()==full.read(filename),f"Candidate repository differs: {filename}")
    with zipfile.ZipFile(io.BytesIO(blob[STARTER])) as portable:
        require(portable.read(NATIVE)==blob[NATIVE],"Portable starter native copy mismatch")
        require({'RUN_PROCEDURES.md','operator/reconcile.py','operator/example/baseline.xlsx','operator/example/challenger.sqlite','RELEASE_SCOPE.md'}<=set(portable.namelist()),"Incomplete portable archive")
    with zipfile.ZipFile(io.BytesIO(blob[NATIVE])) as sas:
        require({'src/enterprise_reconciliation_diagnostic.sas','tests/native_candidate_acceptance.sas',
                 'NATIVE_SAS_CANDIDATE.md','START_NATIVE_REVIEW.md',
                 'historical/native-v1/enterprise_reconciliation_diagnostic.sas'}<=set(sas.namelist()),"Incomplete native archive")
        require(sas.read('src/enterprise_reconciliation_diagnostic.sas')!=sas.read('historical/native-v1/enterprise_reconciliation_diagnostic.sas'),"Native candidate matches historical defective source unexpectedly")
        if repo:
            for path in inventories[NATIVE]:
                local=repo/'release/START_NATIVE_REVIEW.md' if path=='START_NATIVE_REVIEW.md' else repo/path
                require(local.read_bytes()==sas.read(path),f'Native payload disagrees with repository: {path}')
    if site:
        for filename,data in (blob|{SHA:(assets/SHA).read_bytes()}).items():
            require((site/filename).read_bytes()==data,f"Pages asset differs from release: {filename}")
    return {'proposed_version':'1.1.3','release_assets':expected,'zip_members_excluding_manifests':{name:len(checks) for name,checks in inventories.items()},
            'decision_quality': decision_quality,
            'complete_site': complete_site,
            'repo_copies_checked':repo is not None,'site_copies_checked':site is not None,'nested_assets_checked':6, 'result':'pass'}

if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('assets',type=Path);p.add_argument('--repo',type=Path);p.add_argument('--site',type=Path);p.add_argument('--output',type=Path)
    args=p.parse_args();receipt=check_release(args.assets,args.repo,args.site)
    data=json.dumps(receipt,indent=2)+'\n'
    if args.output:
        require(not args.output.resolve().is_relative_to(args.assets.resolve()),"Write the receipt outside the release assets")
        args.output.write_text(data,encoding="utf-8")
    print(data)
