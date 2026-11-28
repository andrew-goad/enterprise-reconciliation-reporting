"""Independently check the published cutoff scorecard against the original-shard recount."""
import argparse
import csv
import json
from pathlib import Path

def main():
    cli=argparse.ArgumentParser(description=__doc__)
    cli.add_argument("scorecard",type=Path)
    cli.add_argument("raw_counts",type=Path)
    cli.add_argument("campaign_summary",type=Path)
    args=cli.parse_args()
    counts=json.loads(args.raw_counts.read_bytes())
    original=json.loads(args.campaign_summary.read_bytes())
    groups={g["id"]:g for g in original["groups"]}
    expected=counts["borderline_by_decision_transition"]
    visited=set()
    levels={}
    with args.scorecard.open(encoding="utf-8-sig",newline="") as f:
        for r in csv.DictReader(f):
            def qty(*keys):
                return int(next(r[key] for key in keys if key in r))
            group=r["comparison"]
            level=r["level"]
            levels[level]=levels.get(level,0)+1
            cell=(level, group,r["baseline"],r["challenger"])
            if cell in visited: raise ValueError(f"Repeated level/case {cell}")
            visited.add(cell)
            if level=="decision group":
                a,b=r["baseline"],r["challenger"]
                total=expected[group][a+" -> "+b]
                moved=total if a!=b else 0
            elif level=="portfolio":
                total=sum(expected[group].values())
                moved=sum(n for k,n in expected[group].items() if len(set(k.split(' -> ')))>1)
            elif level=="campaign":
                total=sum(sum(v.values()) for v in expected.values())
                moved=sum(n for v in expected.values() for k,n in v.items() if len(set(k.split(' -> ')))>1)
            else: raise ValueError(f"Unexpected scorecard level {level}")
            observed=(qty("in_tracked_band","in_band","affected"),qty("in_band_decision_changed","in_tracked_band_decision_changed","affected_moved"),qty("in_band_decision_held","in_band_decision_unchanged","affected_same"))
            if observed!=(total,moved,total-moved):
                raise ValueError(f"{cell} expected {(total,moved,total-moved)}, found {observed}")
            if level=="decision group":
                native=groups[group]["transitions"][a][b]
                if qty("matched_application_comparisons","population")!=native:
                    raise ValueError(f"Wrong original matrix denominator in {cell}")
    if levels!={"portfolio":20,"decision group":320,"campaign":1}:
        raise ValueError(levels)
    print(json.dumps({"result":"pass","scorecard_rows":levels,"check":"Every in-band count, split by decision changed or retained, and every original decision-cell denominator reconciled to separately recounted CDS evidence."},indent=2))
if __name__=="__main__": main()
