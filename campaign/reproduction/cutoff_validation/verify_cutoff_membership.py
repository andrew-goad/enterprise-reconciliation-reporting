"""Recount proximity from all original CDS shards with decimal arithmetic.

python verify_cutoff_membership.py PATH_TO_CDS --output cutoff-membership.json
Hashes cover IDs in source order, encoded as APP-00000001 plus a newline per ID.
"""
import argparse
from collections import Counter
import csv
from decimal import Decimal
import gzip
import hashlib
import json
from pathlib import Path

RULES = {
    "approve_max_estimated_pd_proxy": "pd",
    "approve_max_dti": "dti",
    "decline_min_dti": "dti",
}
OUTCOMES = ("APPROVE", "COUNTEROFFER", "MANUAL_REVIEW", "DECLINE")


def run(source):
    data = source / "site/data/full"
    manifest = json.loads((data / "manifest.json").read_bytes())
    param_files = list(source.rglob("*OUTPUT_strategy_run_parameter_snapshot.csv"))
    if len(param_files) != 1:
        raise ValueError("Expected a single parameter snapshot")
    with param_files[0].open(encoding="utf-8-sig", newline="") as handle:
        policies = {r["module2_run_id"]: json.loads(r["strategy_params_jsonb"], parse_float=Decimal)
                    for r in csv.DictReader(handle)}
    fields = {r: manifest["sourceFields"].index(f) for r, f in RULES.items()}
    used = sorted({n for pair in manifest["groups"].values() for n in pair})
    trackers = {}
    digests = {}
    bounds = {}
    for index in used:
        run_id = manifest["runs"][index]
        p = policies[run_id]
        bounds[index] = {}
        for k in RULES:
            radius = max(Decimal(p[k]) * p["borderline_threshold_buffer_pct"], Decimal("0.000001"))
            bounds[index][k] = (p[k] - radius, p[k] + radius)
        trackers[index] = {k: Counter() for k in ("any", *RULES)}
        digests[index] = {k: hashlib.sha256() for k in ("any", *RULES)}
    clear_counts = {i:Counter() for i in used}
    clear_digests = {i:{k:hashlib.sha256() for k in ("any","approve_max_estimated_pd_proxy","approve_max_dti")} for i in used}
    group_cells = {g:Counter() for g in manifest["groups"]}
    members = {i: bytearray(manifest["applications"]) for i in used}
    previous = 0
    for entry in manifest["shards"]:
        raw = (data / entry["file"]).read_bytes()
        if hashlib.sha256(raw).hexdigest() != entry["sha256"] or entry["first"] != previous + 1:
            raise ValueError("Shard checksum or order mismatch")
        doc = json.loads(gzip.decompress(raw), parse_float=Decimal)
        for num, (profiles, sources, outcomes, results) in enumerate(doc["rows"], entry["first"]):
            identity = f"APP-{num:08d}\n".encode("ascii")
            recorded = {}
            for index in used:
                row = profiles[sources[manifest["runSource"][index]]]
                result = doc["words"][outcomes[results[index]][0]]
                if result not in OUTCOMES:
                    raise ValueError("Unknown outcome")
                recorded[index] = result
                if result == "APPROVE":
                    near_edge = [key for key,(low,_) in bounds[index].items() if key.startswith("approve_") and
                                 Decimal("0") < low - row[fields[key]] <= Decimal("0.0001")]
                    if near_edge:
                        for key in ("any",*near_edge):
                            clear_counts[index][key] += 1
                            clear_digests[index][key].update(identity)
                matched = [key for key, (low, high) in bounds[index].items()
                           if low <= row[fields[key]] <= high]
                if matched:
                    members[index][num - 1] = 1
                    for key in ("any", *matched):
                        trackers[index][key][result] += 1
                        digests[index][key].update(identity)
            for group,(left,right) in manifest["groups"].items():
                if members[left][num-1] or members[right][num-1]:
                    group_cells[group][recorded[left]+" -> "+recorded[right]] += 1
        previous = entry["last"]
    if previous != manifest["applications"] or previous != 50000:
        raise ValueError("Incomplete population")
    pair_counts = {}
    for group, (left, right) in manifest["groups"].items():
        either = hashlib.sha256()
        overlap = total = 0
        for n,(a,b) in enumerate(zip(members[left],members[right]),1):
            if a or b:
                either.update(f"APP-{n:08d}\n".encode("ascii"))
                total += 1
            if a and b:
                overlap += 1
        pair_counts[group] = {"either_count":total,"both_count":overlap,"sorted_either_ids_sha256":either.hexdigest()}
    return {"scope":"Pinned original application values and run-level policy settings, exact-decimal inclusive boundaries, distinct IDs within each policy and gate union.",
            "cds_commit":"ebd2b8e57f26d5ecc879690c1f513e347ce013dc","shards":len(manifest["shards"]),
            "applications_per_run":previous,
            "union_by_pair":pair_counts,
            "near_approvals_by_run":{manifest["runs"][i]:{key:{"count":clear_counts[i][key],"sorted_ids_sha256":h.hexdigest()}
                    for key,h in clear_digests[i].items()} for i in used},
            "borderline_by_decision_transition":{g:{a+" -> "+b:counts[a+" -> "+b] for a in OUTCOMES for b in OUTCOMES} for g,counts in group_cells.items()},
            "pairs":{g:[manifest["runs"][i] for i in pair] for g,pair in manifest["groups"].items()},
            "runs":{manifest["runs"][i]:{key:{"count":sum(counts.values()),"outcomes":{v:counts[v] for v in OUTCOMES},
                    "sorted_ids_sha256":digests[i][key].hexdigest()} for key,counts in measures.items()}
                    for i,measures in trackers.items()}}


if __name__ == "__main__":
    args=argparse.ArgumentParser(description=__doc__)
    args.add_argument("cds",type=Path)
    args.add_argument("--output",type=Path,required=True)
    opts=args.parse_args()
    data=run(opts.cds)
    opts.output.write_text(json.dumps(data,indent=2)+"\n",encoding="utf-8")
    print(f"{len(data['pairs'])} pairs, {len(data['runs'])} distinct runs, {data['shards']} source shards")
