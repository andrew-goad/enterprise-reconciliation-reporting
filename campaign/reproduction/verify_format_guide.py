"""Replay all three displayed sample commands and compare their record-level evidence.

Install the optional readers documented in the guide and the Playwright Python
package used by verify_operator_guide. Pass --shell for a custom PowerShell path.
"""
import argparse
import csv
from decimal import Decimal
import json
import re
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

from playwright.sync_api import sync_playwright
from verify_operator_guide import Guide

EXAMPLES = (
    ("cmd-4", "sample-results", {"format":"csv"}, {"format":"csv"}),
    ("cmd-xlsx-sqlite", "mixed-results", {"format":"xlsx","sheet":"Applications"},
     {"format":"sqlite","table":"decisions"}),
    ("cmd-xpt-csv", "sas-results", {"format":"xpt","member":"DECISIONS"}, {"format":"csv"}),
)
EXPECTED = {"matched":5, "baseline_only":1, "challenger_only":1, "decision_changed":2,
            "any_field_changed":3, "terms_only":1, "all_fields_stable":2,
            "baseline_rows":6, "challenger_rows":6}


def replay(kit, shell):
    guide = Guide()
    guide.feed((kit / "run-your-own.html").read_text(encoding="utf-8"))
    results = []
    baseline_changes = None
    with tempfile.TemporaryDirectory(prefix="reconciliation-format-guide-") as folder:
        work = Path(folder)
        shutil.copytree(kit / "operator", work / "operator", ignore=shutil.ignore_patterns("__pycache__"))
        for block, output, baseline, challenger in EXAMPLES:
            command = guide.blocks[block]
            for doc in ["RUN_PROCEDURES.md", "operator/OPERATOR.md"]:
                if block != "cmd-4" and command not in (kit / doc).read_text(encoding="utf-8"):
                    raise AssertionError(f"{doc} differs from the visitor command {block}")
            if sys.platform != "win32":
                command = command.replace("py -3.12", "& '" + sys.executable.replace("'", "''") + "'")
            ps = work / "example.ps1"
            ps.write_text("$ErrorActionPreference = 'Stop'\n" + command + "\nexit $LASTEXITCODE\n",
                          encoding="utf-8")
            proc = subprocess.run([shell, "-NoLogo", "-NoProfile", "-NonInteractive", "-File", str(ps)],
                                  cwd=work, capture_output=True, text=True)
            if proc.returncode:
                raise RuntimeError(proc.stdout + proc.stderr)
            summary = json.loads((work / output / "summary.json").read_text(encoding="utf-8"))
            assert summary["counts"] == EXPECTED, (output, summary["counts"])
            for side, expected in (("baseline", baseline), ("challenger", challenger)):
                actual = summary["sources"][side]
                assert all(actual.get(k) == v for k,v in expected.items()), (side, actual)
            with (work / output / "field_changes.csv").open(encoding="utf-8-sig", newline="") as stream:
                changes = list(csv.DictReader(stream))
            assert len(changes) == 7
            # Standardize the textual representation of amounts before comparing native source types.
            numeric_keys = ("baseline_value", "challenger_value")
            for row in changes:
                if row["field"] == "amount":
                    for key in numeric_keys:
                        if row[key]:
                            row[key] = str(Decimal(row[key]).normalize())
            if baseline_changes is None:
                baseline_changes = changes
            else:
                assert changes == baseline_changes, (output, changes)
            results.append({"guide_example":block, "baseline":baseline, "challenger":challenger,
                            "matched":summary["counts"]["matched"], "changed_cells":len(changes)})
    return {"examples":results, "same_counts_and_field_changes":True, "powershell_host":str(sys.platform)}


def check_page(kit, chrome):
    sizes = [(320, 650), (390, 844), (1440, 960)]
    with sync_playwright() as engine:
        browser = engine.chromium.launch(executable_path=chrome, args=["--no-sandbox"])
        for width, height in sizes:
            context = browser.new_context(viewport={"width":width, "height":height}, offline=True)
            page = context.new_page()
            page.goto((kit / "run-your-own.html").as_uri())
            assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
            for anchor in ("native-sas", "formats", "mixed"):
                page.locator("#menu summary").click()
                page.locator(f'#menu a[href="#{anchor}"]').click()
                assert page.url.endswith("#" + anchor)
                assert not page.locator("#menu").evaluate("el => el.open")
            for block in ("cmd-native-sas", "cmd-xlsx-sqlite", "cmd-xpt-csv"):
                button = page.locator(f'button[data-copy="{block}"]')
                button.click()
                button.wait_for()
                page.wait_for_function(
                    "(id) => ['Copied','Text selected'].includes(document.querySelector('[data-copy=' + id + ']').textContent)",
                    arg=block)
            context.close()
        browser.close()
    return [width for width, _ in sizes]


def native_example(kit, source):
    guide = Guide()
    html = (kit / "run-your-own.html").read_text(encoding="utf-8")
    guide.feed(html)
    command = guide.blocks["cmd-native-sas"]
    assert html.index('id="native-sas"') < html.index('id="setup"')
    for relative in ("RUN_PROCEDURES.md", "operator/OPERATOR.md"):
        assert command in (kit / relative).read_text(encoding="utf-8")
    assert command.index("data work.A;") < command.index("data work.B;") < command.index("%DATASET_RECONCILIATION_REPORT(")
    assert "proc print data=work.recon_final_report;" in command
    call = re.search(r"%DATASET_RECONCILIATION_REPORT\(\s*(.*?)\s*\);", command, re.S)
    assert call
    pairs = {k.strip():v.strip() for k,v in (a.split("=",1) for a in call.group(1).split(","))}
    assert pairs == {"dA":"work.A", "dB":"work.B", "keys":"loan_id customer_id", "outlib":"work", "check_keys_unique":"YES"}
    if source is not None:
        macro = (source / "src/enterprise_reconciliation_diagnostic.sas").read_text(encoding="utf-8-sig")
        macro = re.sub(r"/\*.*?\*/", "", macro, flags=re.S)
        signature = re.search(r"%macro\s+dataset_reconciliation_report\s*\((.*?)\)\s*;", macro, re.S|re.I)
        assert signature
        keywords = {name.lower() for name in re.findall(r"(\w+)\s*=", signature.group(1))}
        assert all(name.lower() in keywords for name in pairs)
        uat = (source / "tests/reconciliation_uat_validation.sas").read_text(encoding="utf-8-sig")
        assert re.search(r"dA\s*=\s*work\.A,\s*dB\s*=\s*work\.B,\s*keys\s*=\s*loan_id customer_id", uat, re.I)
    return {"first_worked_route":"two SAS library members", "source_signature_and_uat_checked":source is not None,
            "shared_call_across_three_guides":True, "native_macro_executed":False}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kit", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--shell", default="pwsh")
    parser.add_argument("--chromium", default=shutil.which("chromium"))
    parser.add_argument("--sas-source", type=Path, help="Optional pinned original reconciliation repository checkout")
    args = parser.parse_args()
    result = replay(args.kit.resolve(), args.shell)
    result["offline_navigation_and_copy_widths"] = check_page(args.kit.resolve(), args.chromium)
    result["native_sas_example"] = native_example(args.kit.resolve(), args.sas_source)
    print(json.dumps(result, indent=2))
