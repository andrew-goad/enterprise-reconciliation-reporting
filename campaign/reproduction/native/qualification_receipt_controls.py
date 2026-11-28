"""Exercise the campaign driver's completion checks with isolated synthetic controls."""
import argparse
import csv
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess

from prepare_native import FIELDS


# Change the producer only after it has installed its genuine detail and receipt.
# Reusing the token deliberately alters both the return value and the installed row.
SUCCESS = "%let DRR_STATUS=SUCCESS;"
TABLE = "&outlib..RECON_RUN_METADATA"
CASES = {
    "valid": ("", None),
    "rejected": ("%let DRR_STATUS=REJECTED;", "producer did not return SUCCESS"),
    "blank_id": ("%let DRR_RUN_ID=;", "producer returned no run ID"),
    "missing_receipt": ("proc datasets lib=&outlib nolist; delete RECON_RUN_METADATA; quit;",
                        "installed receipt is missing"),
    "wrong_id": ("%let DRR_RUN_ID=WRONGID;", "installed receipt disagrees"),
    "duplicate_receipt": (f"data {TABLE}; set {TABLE}; output; output; run;",
                          "installed receipt disagrees"),
    "wrong_counts": (f"data {TABLE}; set {TABLE}; matched_keys=0; run;", "installed receipt disagrees"),
    "reused_id": (f"%let DRR_RUN_ID=FIXEDCONTROL; data {TABLE}; set {TABLE}; run_id='FIXEDCONTROL'; run;",
                  "run ID already verified for a prior pair"),
}


def prepare(root, candidate):
    source = candidate.read_text(encoding="utf-8")
    if source.count(SUCCESS) != 1:
        raise ValueError("Expected one final producer success assignment")
    root.mkdir(parents=True, exist_ok=False)
    inputs = root / "inputs"
    inputs.mkdir()
    for side, amount in (("left", "100"), ("right", "120")):
        with (inputs / f"{side}.csv").open("w", encoding="ascii", newline="") as handle:
            writer = csv.writer(handle, lineterminator="\n")
            writer.writerow(["application_id", *(name for _, name in FIELDS)])
            for i in range(1, 50_001):
                writer.writerow([f"APP-{i:08d}", "APPROVE", amount if i == 1 else "100",
                                 "", "", "", "", "", "", "", ""])
    (inputs / "mask.csv").write_text("application_id,expected_mask\nAPP-00000001,2\n", encoding="ascii")
    for name, (mutation, _) in CASES.items():
        case = root / name
        for folder in ("runs", "expected", "results"):
            (case / folder).mkdir(parents=True)
        groups = ["CG01", "CG02"] if name == "reused_id" else ["CG01"]
        links = [(inputs / f"{side}.csv", case / "runs" / f"{side}.csv") for side in ("left", "right")]
        for group in groups:
            (case / "results" / group).mkdir()
            links.append((inputs / "mask.csv", case / "expected" / f"{group}.csv"))
        for src, dst in links:
            try:
                os.link(src, dst)
            except OSError:
                shutil.copyfile(src, dst)
        (case / "pairs.sas").write_text("".join(f"%qualify_pair({g},left,right);\n" for g in groups),
                                        encoding="ascii")
        if mutation:
            (case / "candidate.sas").write_text(source.replace(SUCCESS, SUCCESS + "\n" + mutation),
                                                 encoding="utf-8")
        else:
            shutil.copyfile(candidate, case / "candidate.sas")


def execute(root, sas, driver):
    rows = {}
    for name, (_, expected) in CASES.items():
        case = root / name
        env = dict(os.environ, ERR_RUN_ROOT=str(case), ERR_MACRO_FILE=str(case / "candidate.sas"))
        log = case / "native.log"
        result = subprocess.run([sas, "-sysin", str(driver), "-log", str(log), "-noterminal"],
                                env=env, cwd=case, check=False)
        lines = log.read_text(errors="replace").splitlines()
        verified = [line.split()[4] for line in lines if line.startswith("NOTE: CAMPAIGN PAIR VERIFIED ")]
        completed = "NOTE: CAMPAIGN DRIVER COMPLETED ITS REQUESTED PAIRS." in lines
        target = "CG02" if name == "reused_id" else "CG01"
        errors = [line for line in lines if re.match(r"^ERROR[ :0-9-]", line)]
        if expected is None:
            passed = result.returncode == 0 and verified == ["CG01"] and completed and not errors
        else:
            wanted = f"ERROR: CAMPAIGN QUALIFICATION FAILED - {target} {expected}"
            prior = ["CG01"] if name == "reused_id" else []
            passed = result.returncode != 0 and verified == prior and not completed and wanted in lines
        rows[name] = {"exit": result.returncode, "verified_pairs": verified, "expected_failure": expected,
                      "log_sha256": hashlib.sha256(log.read_bytes()).hexdigest(), "pass": passed}
    (root / "results.json").write_text(json.dumps(rows, indent=2) + "\n", encoding="utf-8")
    if not all(row["pass"] for row in rows.values()):
        raise SystemExit("Receipt controls failed. Inspect results.json and the individual SAS logs.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("candidate", type=Path, help="exact candidate SAS macro")
    parser.add_argument("output", type=Path, help="new directory for controls and results")
    parser.add_argument("--sas", help="licensed batch executable; omit to prepare fixtures only")
    args = parser.parse_args()
    root = args.output.resolve()
    prepare(root, args.candidate.resolve())
    if args.sas:
        execute(root, args.sas, Path(__file__).resolve().with_name("qualify_campaign.sas"))
        print("Eight licensed SAS receipt controls passed. See results.json.")
    else:
        print("Prepared eight receipt controls. Licensed SAS has not executed them.")
