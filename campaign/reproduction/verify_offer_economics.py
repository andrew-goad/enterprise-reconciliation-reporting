"""Check how the confirmed policy outcome and offered amount determine the three reported offer metrics.

python reproduction/verify_offer_economics.py PATH_TO_PINNED_CDS --output ../offer_economics.json
Each observation is a side of a registered comparison. A reused run is counted on each use.
"""
import argparse
from collections import Counter
from decimal import Decimal
import gzip
import json
from pathlib import Path

from audit.check_cg06_rule import MANIFEST, PIN, SQL, checked_source, digest, require, source_url

ZERO = Decimal(0)
FIELDS = ("approvedEL", "payment", "pti")
TOLERANCES = (Decimal("0.00000001"), Decimal("0.00000001"), Decimal("0.000000000001"))


def expected(category, amount, src):
    if category == "APPROVE":
        require(amount == src["request"], "An archived full approval differs from the request")
        return src["requestEL"], src["payment"], src["pti"]
    if category == "COUNTEROFFER":
        require(amount is not None and 0 < amount <= src["request"], "Unsupported counteroffer amount")
        return (amount * src["pd"] * src["lgd"],
                src["payment"] * amount / src["request"],
                src["pti"] * amount / src["request"])
    if category == "MANUAL_REVIEW":
        require(amount is None, "A manual-review record carries an amount")
        return None, None, None
    require(category == "DECLINE" and amount == ZERO, "Unexpected nonoffer decision or amount")
    return ZERO, ZERO, ZERO


def check_metrics(want, observed):
    errors = []
    for key, target, actual, tolerance in zip(FIELDS, want, observed, TOLERANCES, strict=True):
        if actual is None or target is None:
            require(actual is target, f"{key}: missing value disagrees with policy treatment")
            errors.append(ZERO)
        else:
            difference = abs(target - actual)
            require(difference <= tolerance, f"{key} expected {target}, found {actual}")
            errors.append(difference)
    return errors


def run(cds):
    checked_source(cds, SQL)
    manifest = json.loads(checked_source(cds, MANIFEST))
    indices = {k:manifest["outcomeFields"].index(k) for k in ("outcome", "approved", *FIELDS)}
    visits = {g:Counter() for g in manifest["groups"]}
    maxima = [ZERO]*3
    for sh in manifest["shards"]:
        compressed = (cds/"site/data/full"/sh["file"]).read_bytes()
        require(digest(compressed)==sh["sha256"], "Shard digest mismatch")
        shard = json.loads(gzip.decompress(compressed), parse_float=Decimal, parse_int=int)
        for seq, (sources, srefs, outcomes, orefs) in enumerate(shard["rows"], sh["first"]):
            # A source record or outcome can be shared by several registered policy comparisons.
            cache = {}
            for gid, sides in manifest["groups"].items():
                for run_id in sides:
                    sk, ok = srefs[manifest["runSource"][run_id]], orefs[run_id]
                    if (sk,ok) not in cache:
                        src=dict(zip(manifest["sourceFields"],sources[sk],strict=True))
                        vals=outcomes[ok]
                        category=shard["words"][vals[indices["outcome"]]]
                        try:
                            actual=tuple(vals[indices[key]] for key in FIELDS)
                            errors=check_metrics(expected(category,vals[indices["approved"]],src),actual)
                        except ValueError as e:
                            raise ValueError(f"{gid} APP-{seq:08d} {manifest['runs'][run_id]}: {e}") from e
                        for j,error in enumerate(errors):
                            maxima[j]=max(error,maxima[j])
                        cache[sk,ok]=category
                    visits[gid][cache[sk,ok]]+=1
    require(len(visits)==20 and all(sum(row.values())==100000 for row in visits.values()), "Incomplete coverage")
    # One cent, one basis point, and null/zero substitutions must each be detected.
    trials=[((ZERO,ZERO,ZERO),(Decimal(".01"),ZERO,ZERO)),
            ((ZERO,ZERO,ZERO),(ZERO,Decimal(".01"),ZERO)),
            ((ZERO,ZERO,ZERO),(ZERO,ZERO,Decimal(".0001"))),
            ((None,None,None),(ZERO,ZERO,ZERO))]
    for want, observed in trials:
        try:
            check_metrics(want,observed)
        except ValueError:
            continue
        raise ValueError("A control with a changed economic value passed")
    return {"source_revision":PIN,"source_rule":source_url(SQL,"#L19835-L19877"),
            "final_outcome_rule":source_url(SQL,"#L23452-L23538"),
            "comparisons":len(visits),"application_pair_side_occurrences":sum(sum(c.values()) for c in visits.values()),
            "economic_values_verified":3*sum(sum(c.values()) for c in visits.values()),
            "mismatched_values":0, "negative_controls_rejected":len(trials),
            "archived_numeric_tolerance":dict(zip(FIELDS,map(str,TOLERANCES))),
            "largest_absolute_difference":dict(zip(FIELDS,map(str,maxima))),
            "decision_side_occurrences":visits,
            "scope":"Given the archived decision and offered amount. Payment and loss measures are modeled; this check does not determine who should receive an offer. A missing value must match exactly."}


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("cds",type=Path)
    p.add_argument("--output",required=True,type=Path)
    args=p.parse_args()
    out=args.output.resolve()
    require(out!=Path(__file__).resolve() and not out.is_relative_to(args.cds.resolve()), "Use a distinct output outside the source checkout.")
    result=run(args.cds)
    out.write_text(json.dumps(result,indent=2)+"\n",encoding="utf-8")
    print(f"Verified {result['economic_values_verified']:,} reported economic values.")
if __name__=="__main__":
    main()
