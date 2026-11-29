"""Rebuild the proposed downloadable release from a clean candidate repository.

python release/build_release.py --repo . --output ../enterprise-reconciliation-assets
--sync-campaign also installs the three derived campaign files for repository/Pages staging.
The output directory must be new. Requires Python 3.10+ with zlib; no network services.
"""
import argparse
import hashlib
from pathlib import Path, PurePosixPath
import shutil
import stat
import tempfile
import zipfile

NATIVE_ZIP = "native-sas-review.zip"
STARTER_ZIP = "reconciliation-starter.zip"
CAMPAIGN_ZIP = "CDS_Campaign_Reconciliation.zip"
EXPORTS = ("CDS_Campaign_Scorecard.pdf", "Campaign_Insights.csv", "Borderline_Narrative_Scorecard.csv")
DIGESTS = "SHA256SUMS.txt"
STARTER_DIGESTS = "STARTER_SHA256SUMS.txt"
NATIVE_BASE = ("src/enterprise_reconciliation_diagnostic.sas","tests/native_candidate_acceptance.sas",
               "tests/verify_native_candidate_source.py","NATIVE_SAS_CANDIDATE.md")
NATIVE_TREES = ("src", "tests", "historical/native-v1")
NATIVE_DOCS = ("docs/reconciliation_job_aid.sas", "docs/reconciliation_learning_aid.sas","docs/reconciliation_outputs_ref.sas")
STARTER_DOCS = ("LICENSE","RUN_PROCEDURES.md","INPUT_SCOPE.md","RELEASE_SCOPE.md")


def files(root):
    result = {}
    for path in sorted(root.rglob("*")):
        rel=path.relative_to(root)
        if "__pycache__" in rel.parts or path.suffix in {".pyc",".pyo"}:
            continue
        if any(part.startswith(".") for part in rel.parts):
            raise ValueError(f"Unexpected hidden item in an asset source: {rel}")
        if path.is_symlink():
            raise ValueError(f"Unexpected symbolic link in an asset: {rel}")
        if path.is_file():
            result[rel.as_posix()]=path.read_bytes()
    return result


def sha(data):
    return hashlib.sha256(data).hexdigest()


def catalog(items):
    return "".join(f"{sha(items[name])}  {name}\n" for name in sorted(items)).encode("utf-8")


def archive(path,items,manifest=DIGESTS):
    if manifest in items:
        raise ValueError(f"A generated manifest was supplied as a source in {path.name}")
    items=dict(items)
    items[manifest]=catalog(items)
    with zipfile.ZipFile(path,"w") as out:
        for name, content in sorted(items.items()):
            member=PurePosixPath(name)
            if (member.is_absolute() or ".." in member.parts or "\\" in name or 
                    any(part.endswith((" ",".")) or ":" in part for part in member.parts)):
                raise ValueError(f"Unsafe or ambiguous archive path: {name}")
            entry=zipfile.ZipInfo(name,(2026,1,1,0,0,0))
            entry.create_system=3
            entry.external_attr=(stat.S_IFREG|0o644)<<16
            out.writestr(entry,content,compress_type=zipfile.ZIP_DEFLATED,compresslevel=9)
    with zipfile.ZipFile(path) as saved:
        if saved.testzip() or len(saved.namelist())!=len(items) or set(saved.namelist())!=set(items):
            raise ValueError(f"Corrupt or incomplete archive: {path.name}")
        for name,data in items.items():
            if saved.read(name)!=data: raise ValueError(f"Archive mismatch for {name}")
    return items[manifest]


def build(repo,out,sync):
    repo=repo.resolve(); out=out.resolve()
    if out.is_relative_to(repo) or out.exists():
        raise ValueError("Choose a new assets directory outside the candidate repository")
    camp=repo/"campaign"
    if not (camp/"index.html").is_file():
        raise ValueError("Missing campaign source under repository/campaign")
    out.parent.mkdir(parents=True,exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="release-stage-",dir=out.parent) as temp:
        staged=Path(temp)/"assets"
        staged.mkdir()
        license_bytes = (repo / "LICENSE").read_bytes()
        if (camp / "LICENSE").read_bytes() != license_bytes:
            raise ValueError("Campaign and project licenses differ")
        native={"LICENSE": license_bytes}
        for folder in NATIVE_TREES:
            for name,data in files(repo/folder).items():
                native[folder+"/"+name]=data
        for name in ("NATIVE_SAS_CANDIDATE.md", "validation/native_candidate_source.json", *NATIVE_DOCS):
            native[name]=(repo/name).read_bytes()
        for name in NATIVE_BASE:
            if name not in native: raise ValueError(f"Missing required native payload {name}")
        native["START_NATIVE_REVIEW.md"]=(repo/"release/START_NATIVE_REVIEW.md").read_bytes()
        archive(staged/NATIVE_ZIP,native)
        source=files(camp)
        for generated in (DIGESTS,STARTER_ZIP,NATIVE_ZIP):
            source.pop(generated,None)
        starter={name:data for name,data in source.items() if name.startswith("operator/") or name in STARTER_DOCS}
        if not set(STARTER_DOCS)<=set(starter):
            raise ValueError("The portable starter is missing its documentation")
        native_bytes=(staged/NATIVE_ZIP).read_bytes()
        starter[NATIVE_ZIP]=native_bytes
        archive(staged/STARTER_ZIP,starter,STARTER_DIGESTS)
        source[NATIVE_ZIP]=native_bytes
        source[STARTER_ZIP]=(staged/STARTER_ZIP).read_bytes()
        if CAMPAIGN_ZIP in source:
            raise ValueError("Remove the recursive campaign ZIP from campaign/ inputs")
        manifest=archive(staged/CAMPAIGN_ZIP,source)
        for name in EXPORTS:
            (staged/name).write_bytes(source[name])
        (staged/DIGESTS).write_bytes(catalog(files(staged)))
        if sync:
            for name in (STARTER_ZIP,NATIVE_ZIP):
                shutil.copyfile(staged/name,camp/name)
            (camp/DIGESTS).write_bytes(manifest)
        staged.rename(out)
    return [(p.name,sha(p.read_bytes())) for p in sorted(out.iterdir())]


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo",type=Path,default=Path(__file__).resolve().parent.parent)
    parser.add_argument("--output",type=Path,required=True)
    parser.add_argument("--sync-campaign",action="store_true")
    args=parser.parse_args()
    for name,digest in build(args.repo,args.output,args.sync_campaign):print(digest,name)

if __name__=="__main__": main()
