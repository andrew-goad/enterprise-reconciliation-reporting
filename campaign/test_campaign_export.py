"""Regression tests for the wide application CSV, including preservation on rejection.

python test_campaign_export.py path/to/CDS [--receipt results.json]
The largest test materializes one 50,000-row pair in a temporary directory.
"""
import argparse
import csv
import hashlib
import json
import shutil
from pathlib import Path
import subprocess
import sys
import tempfile

import export_applications as exporter

HERE=Path(__file__).resolve().parent

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("cds_checkout",type=Path)
    parser.add_argument("--receipt",type=Path)
    args=parser.parse_args()
    repo=args.cds_checkout.resolve()
    results={}
    with tempfile.TemporaryDirectory() as temp:
        target=Path(temp)/"export.csv"
        def run(*options, valid=True, source=repo):
            command=[sys.executable,str(HERE/"export_applications.py"),str(source),*options,"--output",str(target)]
            proc=subprocess.run(command,capture_output=True,text=True)
            if (proc.returncode==0)!=valid:
                raise RuntimeError(f"Unexpected exit {proc.returncode} for {options}: {proc.stderr}")
        def read():
            with target.open(newline="",encoding="utf-8") as f:
                reader=csv.DictReader(f)
                assert reader.fieldnames==exporter.HEADERS
                yield from reader
        def last_hash():
            return hashlib.sha256(target.read_bytes()).hexdigest()

        run("--group","CG02","--application","APP-00037759")
        mortgage,=list(read())
        assert (mortgage["baseline_decision_outcome"],mortgage["challenger_decision_outcome"])==("MANUAL_REVIEW","COUNTEROFFER")
        assert mortgage["baseline_approved_amount"]=="" and float(mortgage["challenger_approved_amount"])==370000
        assert mortgage["offer_movement"]=="GAINED" and "decision_outcome" in mortgage["changed_fields"].split("|")
        results["featured_case"]={"application":mortgage["application_id"],"movement":mortgage["offer_movement"]}

        run("--all-pairs","--application","APP-00037759")
        case_rows=list(read())
        assert len(case_rows)==20 and len({r["comparison_group_id"] for r in case_rows})==20
        results["single_application_all_pairs"]=len(case_rows)

        run("--group","CG02")
        ids=set(); changed=decision=gained=lost=0; unchanged_id=None; zeros=0; nulls=0
        for r in read():
            assert r["application_id"] not in ids and r["comparison_group_id"]=="CG02"
            ids.add(r["application_id"])
            changed+=int(r["any_output_changed"]); decision+=int(r["decision_changed"])
            gained+=r["offer_movement"]=="GAINED"; lost+=r["offer_movement"]=="LOST"
            names=[] if not r["changed_fields"] else r["changed_fields"].split("|")
            assert int(r["changed_field_count"])==len(names)
            if not names:
                unchanged_id=r["application_id"]
            if r["baseline_decision_outcome"]=="DECLINE" and float(r["baseline_approved_amount"])==0:
                zeros+=1
            if r["baseline_decision_outcome"]=="MANUAL_REVIEW" and r["baseline_approved_amount"]=="":
                nulls+=1
        assert (len(ids),decision,changed,gained,lost)==(50000,6884,19098,2839,1476)
        assert zeros==12703 and nulls==7535
        results["full_CG02"]={"matched":len(ids),"decision_changed":decision,"any_output_changed":changed,
                              "gained":gained,"lost":lost,"zero_declines":zeros,"null_reviews":nulls}
        run("--group","CG02","--application",unchanged_id)
        retained,=list(read())
        assert retained["any_output_changed"]=="0" and retained["changed_fields"]==""
        run("--group","CG02","--application",unchanged_id,"--changed-only")
        assert list(read())==[]
        results["unchanged_row"]={"application":unchanged_id,"all_rows":1,"changed_only":0}
        run("--group","CG02","--changed-only")
        only_changed=0
        for r in read():
            assert r["any_output_changed"]=="1" and r["changed_fields"]
            only_changed+=1
        assert only_changed==19098
        results["changed_only_CG02"]=only_changed
        previous=last_hash()
        rejected={}
        for name,opts in (("empty_id",["--group","CG02","--application",""]),
                          ("missing_id",["--group","CG02","--application","APP-00050001"]),
                          ("invalid_group",["--group","CG00"]),
                          ("empty_group",["--group",""])):
            run(*opts,valid=False)
            assert last_hash()==previous
            rejected[name]="rejected; prior CSV preserved"
        # Replace the final shard in a disposable input tree. The preceding 49,900
        # application pairs have already been written to the temporary CSV.
        with tempfile.TemporaryDirectory() as copied:
            staging=Path(copied)
            archive, manifest, _, inputs=exporter.read_inputs(repo)
            shutil.copytree(archive,staging/"site/data/full")
            for info in inputs.values():
                rel=info["path"]
                (staging/rel).parent.mkdir(parents=True,exist_ok=True)
                shutil.copyfile(repo/rel,staging/rel)
            final=staging/"site/data/full"/manifest["shards"][-1]["file"]
            final.write_bytes(b"deliberately invalid test fixture")
            run("--group","CG02",valid=False,source=staging)
            assert last_hash()==previous
            rejected["bad_final_shard"]="rejected after 49,900 pairs; prior CSV preserved"
        results["invalid_controls"]=rejected
        assert not list(p for p in Path(temp).iterdir() if p!=target)
    print(json.dumps(results,indent=2))
    if args.receipt:
        args.receipt.write_text(json.dumps(results,indent=2)+"\n",encoding="utf-8")

if __name__=="__main__":
    main()
