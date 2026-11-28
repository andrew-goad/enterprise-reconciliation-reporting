"""Verify every listed file in an extracted CDS campaign explorer kit."""
import argparse
import hashlib
from pathlib import Path

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("folder", type=Path)
root = parser.parse_args().folder.resolve()
rows = (root / "SHA256SUMS.txt").read_text(encoding="utf-8").splitlines()
seen = set()
for row in rows:
    checksum, relative = row.split("  ", 1)
    path = (root / relative).resolve()
    if not path.is_relative_to(root) or path in seen:
        raise SystemExit(f"Invalid or repeated manifest path: {relative}")
    seen.add(path)
    if hashlib.sha256(path.read_bytes()).hexdigest() != checksum:
        raise SystemExit(f"Checksum mismatch: {relative}")
print(f"Verified {len(seen)} payload files.")
