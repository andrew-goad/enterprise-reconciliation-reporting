"""Prepare typed inputs and independent cell controls for a licensed SAS 9.4 run.

The retained CDS export supplies 10 decision fields and 11 applicant inputs.
Run from any directory. Every input and output is local. No extra packages.
"""
import argparse
import csv
from contextlib import ExitStack
from decimal import Decimal
import gzip
import hashlib
import json
from pathlib import Path
import shutil
import tempfile

MANIFEST_SHA256 = "f75d8c848d1a285844d796d293eb7ae3b44bcbd8442d0d3282329332d07dc934"
FIELDS = (
    ("outcome", "decision_outcome"), ("approved", "approved_amount"),
    ("approvedEL", "approved_expected_loss_amount"), ("payment", "approved_monthly_payment_proxy"),
    ("pti", "approved_payment_to_income_ratio"), ("primary", "primary_reason_code"),
    ("secondary", "secondary_reason_code"), ("tertiary", "tertiary_reason_code"),
    ("path", "decision_path"), ("resolution", "decision_resolution_source"),
)
NUMBER_FIELDS = {1, 2, 3, 4}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def writer(stack, path, header):
    handle = stack.enter_context(path.open("w", encoding="utf-8", newline=""))
    output = csv.writer(handle, lineterminator="\n")
    output.writerow(header)
    return output


def prepare(lookup, root, selection):
    raw = (lookup / "manifest.json").read_bytes()
    require(hashlib.sha256(raw).hexdigest() == MANIFEST_SHA256, "Unexpected CDS manifest revision")
    spec = json.loads(raw)
    require(spec["outcomeFields"] == [k for k, _ in FIELDS], "Unexpected CDS decision schema")
    require(spec["applications"] == 50000 and len(spec["groups"]) == 20, "Unexpected campaign scope")
    groups = sorted(selection or spec["groups"])
    require(len(groups) == len(set(groups)) and set(groups) <= spec["groups"].keys(), "Unknown or repeated pair")
    pairs = {g: spec["groups"][g] for g in groups}
    used = sorted({i for pair in pairs.values() for i in pair})
    pair_info = {}
    for group, (left, right) in pairs.items():
        require(spec["runSource"][left] == spec["runSource"][right], f"{group} inputs differ")
        left_name, right_name = spec["runs"][left], spec["runs"][right]
        pair_info[group] = {
            "baseline": left_name, "challenger": right_name,
            "baseline_execution": spec["executionProvenance"][left_name],
            "challenger_execution": spec["executionProvenance"][right_name],
            "source": spec["sources"][spec["runSource"][left]], "matched": 0,
            "decision_changes": 0, "any_of_ten": 0, "changed_cells": 0,
        }
    for name in ("runs", "expected", "results"):
        (root / name).mkdir()
    with ExitStack() as stack:
        runs = {i: writer(stack, root / "runs" / (spec["runs"][i] + ".csv"),
                          ["application_id"] + [f for _, f in FIELDS]) for i in used}
        checks = {g: writer(stack, root / "expected" / (g + ".csv"),
                            ["application_id", "expected_mask"]) for g in groups}
        previous = 0
        for part in spec["shards"]:
            packed = (lookup / part["file"]).read_bytes()
            require(hashlib.sha256(packed).hexdigest() == part["sha256"], f"Shard mismatch: {part['file']}")
            shard = json.loads(gzip.decompress(packed), parse_float=Decimal)
            rows = shard["rows"]
            require(previous + 1 == shard["first"] == part["first"], "Missing or duplicated application")
            require(len(rows) == part["last"] - previous, "Incomplete shard")
            words = shard["words"]
            for sources, source_refs, decisions, decision_refs in rows:
                previous += 1
                application = f"APP-{previous:08d}"
                require(len(decision_refs) == len(spec["runs"]), f"{application} lost an execution")
                decoded = []
                for vector in decisions:
                    require(len(vector) == len(FIELDS), "Wrong decision width")
                    row = tuple(words[v] if j not in NUMBER_FIELDS and v is not None else v
                                for j, v in enumerate(vector))
                    require(all(len(v.encode("utf-8")) <= 200 for v in row if isinstance(v, str)),
                            "Character value exceeds the declared native import length")
                    decoded.append(row)
                for i, out in runs.items():
                    out.writerow((application, *decoded[decision_refs[i]]))
                for g, (a, b) in pairs.items():
                    left, right = decoded[decision_refs[a]], decoded[decision_refs[b]]
                    mask = sum(1 << j for j, (x, y) in enumerate(zip(left, right)) if x != y)
                    if mask:
                        checks[g].writerow((application, mask))
                    stats = pair_info[g]
                    stats["matched"] += 1
                    stats["decision_changes"] += bool(mask & 1)
                    stats["any_of_ten"] += bool(mask)
                    stats["changed_cells"] += mask.bit_count()
        require(previous == spec["applications"], "Incomplete campaign")
    with (root / "pairs.sas").open("w", encoding="ascii") as output:
        for group, label in pair_info.items():
            (root / "results" / group).mkdir()
            output.write(f"%qualify_pair({group},{label['baseline']},{label['challenger']});\n")
    receipt = {"source_manifest_sha256": MANIFEST_SHA256, "groups": pair_info,
               "field_mask_bits_low_to_high": [name for _, name in FIELDS],
               "consumed_runs": [spec["runs"][i] for i in used], "expected_keys_per_run": previous,
               "scope": "Data prepared; native qualification requires executing the SAS driver."}
    (root / "preparation.json").write_text(json.dumps(receipt, indent=2) + "\n", encoding="utf-8")
    shutil.copyfile(Path(__file__).with_name("qualify_campaign.sas"), root / "qualify_campaign.sas")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("cds_checkout", type=Path)
    parser.add_argument("new_output_directory", type=Path)
    parser.add_argument("--group", action="append", help="Optional registered pair, e.g. CG02. Default: all 20.")
    args = parser.parse_args()
    dst = args.new_output_directory.resolve()
    if dst.exists():
        raise SystemExit("Use a new output directory.")
    dst.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=dst.parent, prefix="cds-prepare-") as staging:
        root = Path(staging) / "ready"
        root.mkdir()
        prepare(args.cds_checkout / "site/data/full", root, args.group)
        root.rename(dst)
    print(f"Prepared {dst}. Run the SAS driver separately.")


if __name__ == "__main__":
    main()
