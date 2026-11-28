"""Reseal altered campaign downloads and exercise the ordinary asset-only release gate."""
import argparse
import hashlib
import io
import json
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
import zipfile

from verify_release import CAMPAIGN, QUALITY_CHECK, SHA


def checksum(data):
    return hashlib.sha256(data).hexdigest()


def update_digest(manifest, member, data):
    entries = [line.split("  ", 1) for line in manifest.decode("utf-8").splitlines()]
    if sum(name == member for _, name in entries) != 1:
        raise ValueError(f"Expected exactly one manifest entry for {member}")
    return "".join(f"{checksum(data) if name == member else value}  {name}\n"
                   for value, name in entries).encode("utf-8")


def alter_download(original, member, before, after):
    # A two-copy fixture must reseal both members in the same manifest.
    members = (member,) if isinstance(member, str) else member
    with zipfile.ZipFile(io.BytesIO(original)) as source:
        replacements = {}
        manifest = source.read(SHA)
        for filename in members:
            stored = source.read(filename)
            if stored.count(before) != 1:
                raise ValueError(f"Expected a unique fixture edit in {filename}")
            replacements[filename] = stored.replace(before, after)
            manifest = update_digest(manifest, filename, replacements[filename])
        replacements[SHA] = manifest
        # Preserve metadata and unrelated payloads. A SHA-only verifier should
        # see the edited reader copy as a perfectly consistent release.
        stream = io.BytesIO()
        with zipfile.ZipFile(stream, "w") as dest:
            for info in source.infolist():
                data = replacements[info.filename] if info.filename in replacements else source.read(info)
                dest.writestr(info, data)
    return stream.getvalue()


def run(assets):
    checker = Path(__file__).resolve().with_name("verify_release.py")
    with TemporaryDirectory() as tmp:
        working = Path(tmp) / "assets"
        shutil.copytree(assets, working)
        output = Path(tmp) / "receipt.json"
        command = [sys.executable, "-B", str(checker), str(working), "--output"]
        subprocess.run([*command, str(output)], check=True, capture_output=True, text=True)
        previous = output.read_bytes()
        baseline = json.loads(previous)
        if baseline["decision_quality"]["result"] != "pass":
            raise ValueError("Genuine download has no passing decision-quality receipt")

        manifest = (working / SHA).read_bytes()
        original = (working / CAMPAIGN).read_bytes()
        html, markdown = "campaign-insights.html", "CAMPAIGN_FINDINGS.md"
        with zipfile.ZipFile(io.BytesIO(original)) as source:
            reading_hashes = {name: checksum(source.read(name)) for name in (html, markdown)}
        if baseline["decision_quality"]["approved_reading_sha256"] != reading_hashes:
            raise ValueError("Passing receipt lacks a verified digest for each downloaded reading copy")
        edition_error = "files differ from the independently approved v1.1.0 edition"
        controls = [
            ("Inherited", "CG20 eligibility and full challenger amounts reversed in HTML", (html,),
             b"a $20,000 counteroffer. The complete challenger offered $17,500",
             b"a $17,500 counteroffer. The complete challenger offered $20,000",
             edition_error),
            ("Inherited", "CG06 archived decline changed to approval in Markdown", (markdown,),
             b"The archived challenger declined this application.",
             b"The archived challenger approved this application.",
             edition_error),
            ("Inherited", "Different verifier shipped in the download", (QUALITY_CHECK,),
             b'if __name__ == "__main__":', b'if False:',
             "Downloaded decision-quality verifier differs from release source"),
        ]
        audit_cases = [
            ("CG06 Baseline and challenger outcomes reversed",
             b"The challenger sent 2,219 failed counteroffers directly to decline. "
             b"The baseline would have sent those same applications to a reviewer.",
             b"The baseline sent 2,219 failed counteroffers directly to decline. "
             b"The challenger would have sent those same applications to a reviewer."),
            ("CG06 fallback applied to every counteroffer",
             b"try the smaller step only after ordinary sizing fails.",
             b"try the smaller step on every counteroffer, even when ordinary sizing succeeds."),
        ]
        for case, before, after in audit_cases:
            for members in ((html,), (markdown,), (html, markdown)):
                controls.append(("RC4 editorial audit", case, members, before, after, edition_error))
        rejected = []
        for index, (check, case, members, before, after, reason) in enumerate(controls):
            changed = alter_download(original, members, before, after)
            (working / CAMPAIGN).write_bytes(changed)
            (working / SHA).write_bytes(update_digest(manifest, CAMPAIGN, changed))
            # Seed a separate receipt path so a broken control cannot mask a later one.
            saved = Path(tmp) / f"receipt-control-{index}.json"
            saved.write_bytes(previous)
            proc = subprocess.run([*command, str(saved)], capture_output=True, text=True)
            if proc.returncode == 0 or reason not in proc.stderr or saved.read_bytes() != previous:
                raise RuntimeError(f"Gate failed control: {case}\n{proc.stdout}\n{proc.stderr}")
            diagnostic = proc.stderr.splitlines()[-1]
            if reason == edition_error and any((name in diagnostic) != (name in members) for name in (html, markdown)):
                raise RuntimeError(f"Expected diagnostic to name changed files {members}: {diagnostic}")
            record = {"check": check, "case": case, "members": list(members), "archive_sha256": checksum(changed),
                      "previous_receipt_preserved": True, "reason": diagnostic}
            if len(members) == 1:
                record["member"] = members[0]
            rejected.append(record)
        return {"result": "pass", "original_archive_sha256": checksum(original),
                "original_receipt_sha256": checksum(previous), "decision_quality": baseline["decision_quality"],
                "resealed_downloads_rejected": rejected}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--assets", required=True, type=Path)
    args = parser.parse_args()
    print(json.dumps(run(args.assets), indent=2))
