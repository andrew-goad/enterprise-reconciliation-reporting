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
    with zipfile.ZipFile(io.BytesIO(original)) as source:
        stored = source.read(member)
        if stored.count(before) != 1:
            raise ValueError(f"Expected a unique fixture edit in {member}")
        changed = stored.replace(before, after)
        replacements = {member: changed, SHA: update_digest(source.read(SHA), member, changed)}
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
        command = [sys.executable, "-B", str(checker), str(working), "--output", str(output)]
        subprocess.run(command, check=True, capture_output=True, text=True)
        previous = output.read_bytes()
        baseline = json.loads(previous)
        if baseline["decision_quality"]["result"] != "pass":
            raise ValueError("Genuine download has no passing decision-quality receipt")

        manifest = (working / SHA).read_bytes()
        original = (working / CAMPAIGN).read_bytes()
        controls = [
            ("CG20 eligibility and full challenger amounts reversed in HTML", "campaign-insights.html",
             b"a $20,000 counteroffer. The complete challenger offered $17,500",
             b"a $17,500 counteroffer. The complete challenger offered $20,000",
             "Downloaded decision-quality exhibit failed"),
            ("CG06 archived decline changed to approval in Markdown", "CAMPAIGN_FINDINGS.md",
             b"The archived challenger declined this application.",
             b"The archived challenger approved this application.",
             "Downloaded decision-quality exhibit failed"),
            ("Different verifier shipped in the download", QUALITY_CHECK,
             b'if __name__ == "__main__":', b'if False:',
             "Downloaded decision-quality verifier differs from release source"),
        ]
        rejected = []
        for case, member, before, after, reason in controls:
            changed = alter_download(original, member, before, after)
            (working / CAMPAIGN).write_bytes(changed)
            (working / SHA).write_bytes(update_digest(manifest, CAMPAIGN, changed))
            proc = subprocess.run(command, capture_output=True, text=True)
            if proc.returncode == 0 or reason not in proc.stderr or output.read_bytes() != previous:
                raise RuntimeError(f"Gate failed control: {case}\n{proc.stdout}\n{proc.stderr}")
            rejected.append({"case": case, "member": member, "archive_sha256": checksum(changed),
                             "previous_receipt_preserved": True, "reason": proc.stderr.splitlines()[-1]})
        return {"result": "pass", "original_archive_sha256": checksum(original),
                "original_receipt_sha256": checksum(previous), "decision_quality": baseline["decision_quality"],
                "resealed_downloads_rejected": rejected}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--assets", required=True, type=Path)
    args = parser.parse_args()
    print(json.dumps(run(args.assets), indent=2))
