"""Replay the reconciliation operator on registered CDS pairs and compare the result with the archived campaign.
Example from the complete kit: python reproduction/verify_operator_campaign.py ../campaign-results/all-pairs.csv --group CG02 --output ../campaign-results/operator-check.json
Omit --group to exercise all twenty registered pairs. --temp-parent selects a disk for temporary CSVs.
"""
import argparse
from collections import Counter
import csv
import hashlib
import json
from contextlib import ExitStack
from decimal import Decimal
from pathlib import Path
import subprocess
import sys
import tempfile

SIDES = ("baseline", "challenger")
DECIMAL_FIELDS = {"approved_amount", "approved_expected_loss_amount", "approved_monthly_payment_proxy", "approved_payment_to_income_ratio"}
KIT = Path(__file__).resolve().parent.parent

def split_inputs(source, pairs, fields, root):
    """Preserve original ID, run and all ten outputs. Do not feed the archived difference flags to the runner."""
    with ExitStack() as stack:
        writers = {}
        for pair in pairs:
            sub = root / pair
            sub.mkdir()
            for side in SIDES:
                f = stack.enter_context((sub / (side+".csv")).open("w", encoding="utf-8", newline=""))
                writers[pair,side] = csv.writer(f)
                writers[pair,side].writerow(["application_id","run_id",*fields])
        with source.open(encoding="utf-8-sig", newline="") as f:
            reader = csv.reader(f)
            header = next(reader)
            pos = {name:i for i,name in enumerate(header)}
            indices = {s:[pos["application_id"],pos[s+"_module2_run_id"],*[pos[s+"_"+field] for field in fields]] for s in SIDES}
            for row in reader:
                pair = row[pos["comparison_group_id"]]
                if pair in pairs:
                    for s in SIDES:
                        writers[pair,s].writerow(row[i] for i in indices[s])

def check(g, cells, root, config, sources=None, selectors=()):
    pair = g["id"]
    work = root / pair
    with tempfile.TemporaryDirectory(dir=work) as run:
        out = Path(run) / "output"
        baseline, challenger = sources or (work/"baseline.csv", work/"challenger.csv")
        call=[sys.executable,str(KIT/"operator/reconcile.py"),"--baseline",str(baseline),"--challenger",str(challenger),"--config",str(config),"--output",str(out),*selectors]
        sub = subprocess.run(call,capture_output=True,text=True)
        if sub.returncode:
            raise RuntimeError(f"{pair} runner returned {sub.returncode}: {sub.stderr} {sub.stdout}")
        summary = json.loads((out/"summary.json").read_text(encoding="utf-8"))
        counts = summary.get("counts",summary)
        def equals(actual, expected, label):
            if actual != expected:
                raise ValueError(f"{pair} {label}: {actual} != {expected}")
        n, changed, any_change = g["matched"],g["decision_changed"],g["any_output_changed"]
        wanted = dict(baseline_rows=n,challenger_rows=n,matched=n,baseline_only=0,challenger_only=0,decision_changed=changed,any_field_changed=any_change,terms_only=any_change-changed,all_fields_stable=n-any_change)
        for k,v in wanted.items():
            equals(counts[k],v,k)
        with (out/"decision_groups.csv").open(encoding="utf-8-sig", newline="") as f:
            rows={(r["baseline_decision"], r["challenger_decision"]):r for r in csv.DictReader(f)}
        keys={(a,b) for a in g["transitions"] for b in g["transitions"][a]}
        if not set(rows).issubset(keys):
            raise ValueError(f"{pair} unrecognized decision group")
        observed_fields = Counter()
        with (out/"field_changes.csv").open(encoding="utf-8-sig", newline="") as f:
            for field in csv.DictReader(f):
                observed_fields[(field["baseline_decision"],field["challenger_decision"],field["field"])] += 1
        expected_fields = {(a,b,field):number for a,b in keys for field,number in cells[a][b]["field_counts"].items() if number}
        equals(dict(observed_fields),expected_fields,"all field-change counts by decision pair")
        for a,b in sorted(keys):
            cell=cells[a][b]
            count=g["transitions"][a][b]
            r=rows.get((a,b))
            equals(int(r["matched"]) if r else 0,count,f"{a}/{b} matched")
            if not count:
                continue
            for key,expected in [("any_field_changed",cell["any_output_changed"]),("amount_changed",cell["field_counts"]["approved_amount"])]:
                equals(int(r[key]),expected,f"{a}/{b} {key}")
            for side in SIDES:
                raw = r[side+"_amount_total"]
                cents = Decimal(raw or "0") * 100
                equals(cents,cell[side+"_cents"],f"{a}/{b} {side} principal")
        return {"id":pair, **wanted,"matrix_cells_checked":len(keys),"field_counts_checked":sum(len(cells[a][b]["field_counts"]) for a,b in keys),"nonempty_cells_checked":sum(1 for trans in g["transitions"].values() for n in trans.values() if n),"report_generated":(out/"report.html").is_file()}

def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument("wide_csv",type=Path)
    ap.add_argument("--group", action="append",help="One registered comparison, repeatable")
    ap.add_argument("--output",type=Path,required=True)
    ap.add_argument("--temp-parent",type=Path)
    args=ap.parse_args()
    meta=json.loads((KIT/"campaign.json").read_text(encoding="utf-8"))
    cells=json.loads((KIT/"decision_groups.json").read_text(encoding="utf-8"))
    groups={g["id"]:g for g in meta["groups"]}
    selected=sorted(set(args.group or groups))
    if set(selected)-groups.keys():ap.error("Choose a registered comparison")
    if args.output.exists() or args.output.resolve()==args.wide_csv.resolve():ap.error("Choose a new receipt file")
    fields=meta["contract"]["outcome_fields"]
    with tempfile.TemporaryDirectory(dir=args.temp_parent) as scratch:
        root=Path(scratch)
        cfg=root/"config.json"
        cfg.write_text(json.dumps({"keys":["application_id"],"decision":{"name":"decision_outcome","baseline":"decision_outcome","challenger":"decision_outcome"},
          "fields":[{"name":f,"type":"decimal" if f in DECIMAL_FIELDS else "text"} for f in fields if f!="decision_outcome"],
          "amount_field":"approved_amount","reason_field":"primary_reason_code","exclude":["run_id"]}),encoding="utf-8")
        split_inputs(args.wide_csv, set(selected), fields, root)
        result=[]
        for pair in selected:
            result.append(check(groups[pair],cells[pair],root,cfg))
            print(f"{pair} verified",flush=True)
    if not all(x["report_generated"] for x in result):
        raise RuntimeError("A run did not produce a local HTML report")
    with args.wide_csv.open("rb") as f:
        checksum=hashlib.file_digest(f,"sha256").hexdigest()
    receipt={"source_csv_sha256":checksum,"groups":result,"matched_pairs":sum(x["matched"] for x in result),"matrix_cells_checked":sum(x["matrix_cells_checked"] for x in result)}
    args.output.write_text(json.dumps(receipt,indent=2)+"\n",encoding="utf-8")
if __name__=="__main__":main()
