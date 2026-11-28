"""Exercise the portable reader on all 50,000 CG02 application pairs as Excel versus SQLite.

From the extracted kit:
python reproduction/verify_cg02_mixed_sources.py ../campaign-results/all-pairs.csv --output ../campaign-results/cg02-mixed.json
Install openpyxl for Excel. Inputs are created in a temporary folder; the original paired export is read-only.
"""
import argparse
import csv
from decimal import Decimal
import json
from pathlib import Path
import sqlite3
import tempfile

from openpyxl import Workbook
from verify_operator_campaign import check, split_inputs, KIT, DECIMAL_FIELDS

def build_tables(work):
    """Write text identifiers and precise ratio columns unchanged. Store the offered amount as numeric."""
    book=Workbook(write_only=True)
    guide=book.create_sheet("Notes")
    guide.append(["Select the Decisions worksheet."])
    sheet=book.create_sheet("Decisions")
    with (work/"baseline.csv").open(newline="",encoding="utf-8") as f:
        reader=csv.reader(f)
        header=next(reader)
        money=header.index("approved_amount")
        sheet.append(header)
        for row in reader:
            values=[s if s else None for s in row]
            if row[money]:
                values[money]=float(Decimal(row[money]))
            sheet.append(values)
    excel=work/"baseline.xlsx"
    book.save(excel)
    db_file=work/"challenger.sqlite"
    db=sqlite3.connect(db_file)
    try:
        db.execute('CREATE TABLE notes ("description" TEXT)')
        db.execute('INSERT INTO notes VALUES (?)',("Select the decisions table.",))
        # The headers are the fixed CDS contract, read from the pinned wide exporter.
        quoted=", ".join('"'+h.replace('"','""')+'" '+("NUMERIC" if h=="approved_amount" else "TEXT") for h in header)
        db.execute("CREATE TABLE decisions ("+quoted+")")
        with (work/"challenger.csv").open(encoding="utf-8",newline="") as f:
            reader=csv.reader(f)
            if next(reader)!=header:
                raise ValueError("CG02 extracted headers disagree")
            db.executemany("INSERT INTO decisions VALUES ("+",".join("?" for _ in header)+")",
                           (tuple(None if not val else val for val in r) for r in reader))
        db.commit()
    finally:
        db.close()
    return excel,db_file

def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument("wide_csv",type=Path)
    ap.add_argument("--output",required=True,type=Path)
    ap.add_argument("--temp-parent",type=Path)
    args=ap.parse_args()
    if args.output.exists() or args.output.resolve()==args.wide_csv.resolve():
        ap.error("Use a new path for the result.")
    meta=json.loads((KIT/"campaign.json").read_text(encoding="utf-8"))
    cells=json.loads((KIT/"decision_groups.json").read_text(encoding="utf-8"))
    fields=meta["contract"]["outcome_fields"]
    group=next(g for g in meta["groups"] if g["id"]=="CG02")
    with tempfile.TemporaryDirectory(dir=args.temp_parent) as d:
        root=Path(d)
        split_inputs(args.wide_csv,{"CG02"},fields,root)
        sources=build_tables(root/"CG02")
        cfg=root/"config.json"
        cfg.write_text(json.dumps({"keys":["application_id"],"decision":"decision_outcome","fields":[{"name":f,"type":"decimal" if f in DECIMAL_FIELDS else "text"} for f in fields if f!="decision_outcome"], "exclude":["run_id"],"amount_field":"approved_amount","reason_field":"primary_reason_code"}),encoding="utf-8")
        receipt=check(group,cells["CG02"],root,cfg,sources=sources,
                      selectors=("--baseline-sheet","Decisions","--challenger-table","decisions"))
    receipt.update(baseline="XLSX worksheet Decisions",challenger="SQLite table decisions",
                   amount_totals="Matched independently archived totals in every nonempty cell.",
                   scope="Staged synthetic CDS data. Identifiers and high-precision attributes retained as text; proposed principal stored as numeric.")
    args.output.write_text(json.dumps(receipt,indent=2)+"\n",encoding="utf-8")
    print(json.dumps(receipt))
if __name__=="__main__":main()
