"""Create the local workbook, database and tab-delimited examples from the two original sample CSVs.

python reproduction/build_format_examples.py operator/example ../new-examples
Requires openpyxl. Choose a new destination to preserve existing examples.
"""
import argparse
import csv
from decimal import Decimal
from pathlib import Path
import sqlite3

from openpyxl import Workbook
from openpyxl.styles import Font, PatternFill
from openpyxl.utils import get_column_letter


def load(path):
    with path.open(encoding="utf-8-sig", newline="") as f:
        return list(csv.reader(f))


def amount(raw):
    if raw == "":
        return None
    value = Decimal(raw)
    if value != value.to_integral_value():
        raise ValueError("The bundled source example should contain whole-dollar amounts.")
    return int(value)


def build(source, dest):
    before, after = [load(source / name) for name in ("baseline.csv", "challenger.csv")]
    if before[0] != ["application_id", "decision", "amount", "reason", "run_id"] or after[0] != ["application_id", "new_decision", "amount", "reason", "run_id"]:
        raise ValueError("Unrecognized sample header")
    dest.mkdir(parents=True, exist_ok=False)
    wb = Workbook()
    wb.properties.creator = "Andrew Goad · Enterprise reconciliation tool"
    wb.properties.title = "Baseline application decisions"
    ws = wb.active
    ws.title = "Applications"
    ws.append(before[0])
    for key, decision, dollars, reason, run in before[1:]:
        ws.append([key, decision, amount(dollars), reason, run])
    ws.freeze_panes = "B2"
    ws.auto_filter.ref = ws.dimensions
    for i, h in enumerate((23, 23, 18, 34, 16), 1):
        ws.column_dimensions[get_column_letter(i)].width = h
    for c in ws[1]:
        c.font = Font(name="Calibri", color="FFFFFF", bold=True)
        c.fill = PatternFill("solid", fgColor="14575B")
    for (c,) in ws.iter_rows(min_row=2, min_col=3, max_col=3):
        c.number_format = '#,##0.00'
    notes = wb.create_sheet("Notes")
    notes.column_dimensions["A"].width = 90
    notes.append(["Synthetic baseline decisions"])
    notes.append(["Use the Applications worksheet to reconcile the six records with the challenger database."])
    notes.append(["An empty amount means no amount was recorded. A numeric zero is kept as zero."])
    wb.save(dest/"baseline.xlsx")
    with (dest/"baseline.tsv").open("w", encoding="utf-8", newline="") as f:
        csv.writer(f, delimiter="\t").writerows(before)
    conn = sqlite3.connect(dest/"challenger.sqlite")
    try:
        with conn:
            conn.execute("CREATE TABLE decisions(application_id TEXT PRIMARY KEY, new_decision TEXT NOT NULL, amount NUMERIC, reason TEXT, run_id TEXT)")
            conn.executemany("INSERT INTO decisions VALUES (?,?,?,?,?)", ((key, dec, amount(cash), why, run) for key, dec, cash, why, run in after[1:]))
            conn.execute("CREATE TABLE notes(note TEXT NOT NULL)")
            conn.execute("INSERT INTO notes VALUES (?)", ("Synthetic challenger decisions for the reconciliation starter. Select the decisions table.",))
    finally:
        conn.close()


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("source", type=Path)
    ap.add_argument("destination", type=Path)
    args = ap.parse_args()
    build(args.source, args.destination)
