"""Verify 16 local input-format pairs and targeted fidelity/error controls using the installed operator.

From the extracted kit: python reproduction/verify_input_formats.py . --output ../format-validation.json
Requires openpyxl. The archived CSV example fixes the expected outcomes independently of the new readers.
"""
import argparse
import csv
from datetime import date, datetime
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import tempfile

import openpyxl

FORMATS = ("csv", "tsv", "xlsx", "sqlite")
COUNTS = {"matched": 5, "baseline_only": 1, "challenger_only": 1, "decision_changed": 2,
          "any_field_changed": 3, "terms_only": 1, "all_fields_stable": 2, "baseline_rows": 6, "challenger_rows": 6}
# All seven original field differences, including a true NULL-to-zero change.
CHANGES = {
    ("A-001","decision","Counteroffer","Review"), ("A-001","amount",Decimal(18000),None),
    ("A-001","reason","Payment limit","Manual review required"),
    ("A-002","decision","Review","Decline"), ("A-002","amount",None,Decimal(0)),
    ("A-002","reason","No viable offer","Policy stop"), ("A-003","amount",Decimal(20000),Decimal(16000))
}


def check(condition, msg):
    if not condition:
        raise ValueError(msg)


def read_csv(path):
    with path.open(encoding="utf-8-sig", newline="") as f:
        return list(csv.DictReader(f))


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def number(v):
    return None if v == "" else Decimal(v)


def canonical(row):
    return {k: number(v) if k.endswith(".amount") else v for k, v in row.items()}


def changes(output):
    return {(r["key.application_id"],r["field"],number(r["baseline_value"]) if r["field"]=="amount" else r["baseline_value"],
             number(r["challenger_value"]) if r["field"]=="amount" else r["challenger_value"]) for r in read_csv(output/"field_changes.csv")}


def checked_report(folder):
    summary = json.loads((folder/"summary.json").read_text())
    check(summary["counts"] == COUNTS, "Population or category counts differ from the sealed six-row example")
    check(summary["status"] == "completed_with_unmatched", "Orphans were hidden")
    check(changes(folder) == CHANGES and len(read_csv(folder/"field_changes.csv")) == 7, "Field difference values or multiplicities changed")
    apps = [canonical(r) for r in read_csv(folder/"applications.csv")]
    check({r["key.application_id"] for r in apps}=={f"A-{n:03d}" for n in range(1,8)}, "Application set")
    check({r["key.application_id"]:r["presence"] for r in apps}=={
        **{f"A-{n:03d}":"matched" for n in range(1,6)},"A-006":"baseline_only","A-007":"challenger_only"}, "Pairing direction")
    groups = read_csv(folder/"decision_groups.csv")
    check(len(groups) == 5 and sum(int(r["matched"]) for r in groups) == 5, "Group population")
    members = []
    for r in groups:
        linked = [canonical(a) for a in read_csv(folder/r["members_file"])]
        check(len(linked)==int(r["matched"]), "Group download count")
        for a in linked:
            check(a["baseline.decision"]==r["baseline_decision"] and a["challenger.decision"]==r["challenger_decision"], "Wrong group member")
        members.extend(linked)
    check(len(members)==5 and all(a in apps for a in members), "Mismatched application and group detail")
    check((folder/"report.html").is_file(), "HTML report missing")
    return apps, groups


def make_alternates(folder, example):
    paths = {}
    for name in ("baseline","challenger"):
        rows = read_csv(example/(name+".csv"))
        columns = list(rows[0])
        xlsx = folder/(name+".xlsx")
        sqlite = folder/(name+".sqlite")
        tsv = folder/(name+".tsv")
        # The documented input pair is exercised from the delivered binaries directly.
        if name == "baseline":
            xlsx = example/"baseline.xlsx"
            tsv = example/"baseline.tsv"
        else:
            wb = openpyxl.Workbook(); ws = wb.active; ws.title = "Applications"
            ws.append(columns)
            for r in rows:
                ws.append([int(Decimal(r[k])) if k=="amount" and r[k] else (r[k] or None) for k in columns])
            wb.create_sheet("Notes").append(["Example only"])
            wb.save(xlsx)
            with tsv.open("w", encoding="utf-8", newline="") as f:
                writer = csv.DictWriter(f, fieldnames=columns, delimiter="\t")
                writer.writeheader(); writer.writerows(rows)
        if name == "challenger":
            sqlite = example/"challenger.sqlite"
        else:
            c = sqlite3.connect(sqlite)
            try:
                with c:
                    c.execute('CREATE TABLE decisions(application_id TEXT PRIMARY KEY, decision TEXT, amount NUMERIC, reason TEXT, run_id TEXT)')
                    c.executemany("INSERT INTO decisions VALUES (?,?,?,?,?)", ([r[k] or None for k in columns] for r in rows))
                    c.execute("CREATE TABLE notes(message TEXT)")
            finally:
                c.close()
        paths[name] = {"csv":example/(name+".csv"),"tsv":tsv,"xlsx":xlsx,"sqlite":sqlite}
    return paths


def cli(script,b,c,config,out,extra=(),*,ok=True):
    cmd = [sys.executable,str(script),"--baseline",str(b),"--challenger",str(c),"--config",str(config),"--output",str(out),*extra]
    done = subprocess.run(cmd, capture_output=True, text=True)
    check((done.returncode==0)==ok, f"{'Failed' if ok else 'Unexpected acceptance'}: {out.name}: {done.stderr[:400]}")
    if not ok:
        check(not out.exists(), f"Rejected input replaced an output: {out.name}")
        check(bool(done.stderr.strip()), "Rejected without an explanation")
    return done


def options(side, fmt):
    if fmt=="sqlite": return ["--"+side+"-table","decisions"]
    if fmt=="xlsx": return ["--"+side+"-sheet","Applications"]
    return []


def backup_hash(source, destination):
    original = sqlite3.connect(source.resolve().as_uri()+"?mode=ro", uri=True)
    snapshot = sqlite3.connect(destination)
    try:
        original.backup(snapshot)
    finally:
        snapshot.close()
        original.close()
    return digest(destination)


def run(kit,temp):
    ex = kit/"operator/example"; script = kit/"operator/reconcile.py"; cfg = ex/"config.json"
    files = make_alternates(temp,ex)
    # Compare the published snapshot receipts against fresh backups made without using the operator.
    db_hashes = {side: backup_hash(paths["sqlite"], temp/f"expected-{side}.db") for side, paths in files.items()}
    pairs = []
    reference = None
    for f1 in FORMATS:
        for f2 in FORMATS:
            out = temp/f"{f1}-to-{f2}"
            b,c=files["baseline"][f1],files["challenger"][f2]
            before = (digest(b),digest(c))
            cli(script,b,c,cfg,out,[*options("baseline",f1),*options("challenger",f2)])
            metadata = json.loads((out/"summary.json").read_text())["sources"]
            for side, actual_format in (("baseline",f1),("challenger",f2)):
                m=metadata[side]
                check(m["format"]==actual_format, "Provenance format")
                if actual_format=="sqlite":
                    check(m["table"]=="decisions" and m["hash_scope"]=="consistent_sqlite_backup_bytes","Database provenance")
                    check(m["sha256"]==db_hashes[side],"Recorded database snapshot differs from independent backup")
                else:
                    check(m["hash_scope"]=="source_file_bytes" and m["sha256"]==digest(files[side][actual_format]),"Source provenance digest")
                    if actual_format=="xlsx":
                        check(m["sheet"]=="Applications","Worksheet identity")
            result = checked_report(out)
            if reference is None: reference=result
            check(result==reference,f"{f1}/{f2} application, group or narrative values diverged from CSV")
            check(before==(digest(b),digest(c)),f"Changed source bytes {f1}/{f2}")
            pairs.append(f"{f1} to {f2}")

    result = {"format_pairs":pairs, "paired_runs_checked":len(pairs),
              "counts_per_run":COUNTS,"field_differences_per_run":7,
              "five_group_downloads_and_all_seven_field_values_agree_with_csv":True,
              "source_bytes_unchanged_after_each_run":True,
              "source_hashes_and_sheet_table_provenance_checked":True}
    XLS = files["baseline"]["xlsx"]; DB = files["challenger"]["sqlite"]
    tsv=files["baseline"]["tsv"]
    failed=[]
    def reject(name,b,c,args):
        cli(script,b,c,cfg,temp/("reject-"+name),args,ok=False)
        failed.append(name)

    reject("ambiguous-sheet",XLS,DB,options("challenger","sqlite"))
    reject("ambiguous-table",XLS,DB,options("baseline","xlsx"))
    reject("unknown-sheet",XLS,DB,["--baseline-sheet","not present",*options("challenger","sqlite")])
    reject("unknown-table",XLS,DB,[*options("baseline","xlsx"),"--challenger-table","not present"])
    reject("sheet-for-delimited",tsv,DB,["--baseline-sheet","Applications",*options("challenger","sqlite")])
    badxlsx = temp/"misnamed.xlsx"; badxlsx.write_bytes(ex.joinpath("baseline.csv").read_bytes())
    reject("invalid-workbook-bytes",badxlsx,DB,options("challenger","sqlite"))
    baddb = temp/"misnamed.db"; baddb.write_bytes(b"flat text,not a database")
    reject("invalid-database-bytes",XLS,baddb,[*options("baseline","xlsx"),*options("challenger","sqlite")])
    for name, cell, value, style in [("duplicate-worksheet-key","A3","A-001",None),("formula-in-compared-amount","C2","=18000",None),("formatted-numeric-key","A2",1,"00000")]:
        altered=temp/(name+".xlsx"); wb=openpyxl.load_workbook(XLS); ws=wb["Applications"]
        ws[cell]=value
        if style:ws[cell].number_format=style
        wb.save(altered)
        reject(name,altered, DB,[*options("baseline","xlsx"),*options("challenger","sqlite")])
    result["invalid_cases_rejected_without_output"]=failed

    custom_before=temp/"calendar.xlsx"; same=temp/"calendar.tsv"
    wb=openpyxl.Workbook();ws=wb.active;ws.title="Calendar"
    ws.append(["key","status","asof","timestamp"])
    ws.append(["00001","Review",date(2025,1,2),datetime(2025,1,2,9,15,0)])
    ws.append(["1","Review",date(2025,1,2),datetime(2025,1,2,9,15,0)])
    for i in (2,3):ws[f"C{i}"].number_format="yyyy-mm-dd";ws[f"D{i}"].number_format="yyyy-mm-dd hh:mm:ss"
    wb.save(custom_before)
    same.write_text("key\tstatus\tasof\ttimestamp\n00001\tReview\t2025-01-02\t2025-01-02T09:15:00\n1\tReview\t2025-01-02\t2025-01-02T09:15:00\n")
    custom_cfg=temp/"calendar.json"; custom_cfg.write_text(json.dumps({"keys":["key","asof"],"decision":"status","fields":["timestamp"]}))
    out=temp/"calendar-result";cli(script,custom_before,same,custom_cfg,out)
    with (out/"summary.json").open() as f: custom=json.load(f)
    check(custom["counts"]["all_fields_stable"]==2 and custom["counts"]["matched"]==2, "ISO dates/datetimes and text keys")
    check({r["key.key"] for r in read_csv(out/"applications.csv")}=={"00001","1"}, "Numeric-looking identifiers collapsed")
    result["calendar_and_zero_padded_text_key_agree_with_tsv"] = True

    # A committed change still in the SQLite WAL must be visible to the snapshot reader.
    wal=temp/"writer.sqlite"; shutil.copyfile(DB,wal)
    db=sqlite3.connect(wal)
    try:
        check(db.execute("PRAGMA journal_mode=WAL").fetchone()[0]=="wal","WAL mode unavailable")
        db.execute("PRAGMA wal_autocheckpoint=0");db.execute("UPDATE decisions SET amount=15500 WHERE application_id='A-003'");db.commit()
        check(Path(str(wal)+"-wal").stat().st_size>0,"No pending committed WAL change")
        wal_before=digest(wal),digest(Path(str(wal)+"-wal"))
        out=temp/"wal-result";cli(script,tsv,wal,cfg,out,options("challenger","sqlite"))
        a=next(a for a in read_csv(out/"applications.csv") if a["key.application_id"]=="A-003")
        check(number(a["challenger.amount"])==Decimal(15500),"Committed SQLite WAL record lost")
        check(wal_before==(digest(wal),digest(Path(str(wal)+"-wal"))),"Changed database or committed WAL content")
    finally:
        db.close()
    result["committed_wal_update_observed_and_main_wal_bytes_unchanged"]=True
    result["dependencies"]={"openpyxl":openpyxl.__version__,"sqlite":sqlite3.sqlite_version,"python":sys.version.split()[0]}
    return result


if __name__ == "__main__":
    ap=argparse.ArgumentParser(description=__doc__); ap.add_argument("kit",type=Path);ap.add_argument("--output",type=Path,required=True)
    args=ap.parse_args()
    if args.output.exists():ap.error("Choose a new receipt file")
    with tempfile.TemporaryDirectory(prefix="reconciliation-format-test-") as tmp:
        res=run(args.kit.resolve(),Path(tmp))
    args.output.write_text(json.dumps(res,indent=2)+"\n",encoding="utf-8")
    print(f"Verified {len(res['format_pairs'])} pairs and rejected {len(res['invalid_cases_rejected_without_output'])} invalid inputs.")
