"""Run tamper controls on copies while leaving the original CSV and site intact."""
import argparse
import csv
import json
import shutil
from pathlib import Path
from tempfile import TemporaryDirectory

from check_narrative_scorecard import validate_scorecard
from verify_cutoff_membership import SCORECARD_COLUMNS


def rejected(check, reason):
    try:
        check()
    except ValueError as error:
        if reason not in str(error):
            raise AssertionError(f"Expected {reason!r}, got {error}") from error
        return str(error)
    raise AssertionError(f"Altered fixture passed: {reason}")


def checks(campaign, chromium=None):
    raw = json.loads((campaign / "reproduction/cutoff_validation/original-source-membership.json").read_bytes())
    summary = json.loads((campaign / "campaign.json").read_bytes())
    scorecard = campaign / "Borderline_Narrative_Scorecard.csv"
    with scorecard.open(encoding="utf-8-sig", newline="") as handle:
        genuine = list(csv.DictReader(handle))
    results = {}
    with TemporaryDirectory() as tmp:
        copy = Path(tmp) / "scorecard.csv"

        def write(rows):
            with copy.open("w", encoding="utf-8", newline="") as out:
                writer = csv.DictWriter(out, fieldnames=genuine[0])
                writer.writeheader()
                writer.writerows(rows)

        def check():
            return validate_scorecard(copy, raw, summary)

        def at(rows, destination):
            return next(row for row in rows if (
                row["level"], row["comparison"], row["baseline"], row["challenger"]
            ) == ("decision group", "CG02", "COUNTEROFFER", destination))

        write(genuine)
        results["genuine_numeric_values"] = check()["numeric_values_checked"]
        # Exercise every measure at the visitor's decision-pair level.
        for field in SCORECARD_COLUMNS:
            rows = [row.copy() for row in genuine]
            target = at(rows, "APPROVE")
            target[field] = str(int(target[field]) + 1)
            write(rows)
            results[field] = rejected(check, field)

        rows = [row.copy() for row in genuine]
        for destination, delta in (("APPROVE", -1), ("COUNTEROFFER", 1)):
            row = at(rows, destination)
            for field, change in (("in_band_baseline_only", delta), ("in_band_challenger_only", -delta)):
                row[field] = str(int(row[field]) + change)
        write(rows)
        results["balanced_side_swap"] = rejected(check, "in_band_baseline_only")

        write(genuine[:-1])
        results["missing_row"] = rejected(check, "Missing scorecard row")
        write([*genuine, genuine[-1]])
        results["duplicate_row"] = rejected(check, "repeated")

        if chromium:
            # Leave the CSV genuine. Change only what the visitor reads in the browser.
            from verify_borderline_narratives import verify_browser
            mirror = Path(tmp) / "campaign"
            shutil.copytree(campaign, mirror)
            js = mirror / "borderline-narrative-data.js"
            text = js.read_text(encoding="utf-8").strip()
            prefix = "window.CDSBorderlineNarrativeCounts="
            counts = json.loads(text.removeprefix(prefix).removesuffix(";"))
            cells = counts["pairs"]["CG02"]["cells"]
            for key, delta in (("COUNTEROFFER|APPROVE", -1), ("COUNTEROFFER|COUNTEROFFER", 1)):
                cells[key]["only_baseline"] += delta
                cells[key]["only_challenger"] -= delta
            js.write_text(prefix + json.dumps(counts) + ";\n", encoding="utf-8")
            results["rendered_only_side_swap"] = rejected(
                lambda: verify_browser(mirror, chromium), "Rendered side split CG02 COUNTEROFFER -> APPROVE"
            )
    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--campaign", type=Path, default=Path(__file__).resolve().parents[2])
    parser.add_argument("--chromium", help="Also check a deliberately altered offline page with Playwright")
    parser.add_argument("--output", type=Path)
    opts = parser.parse_args()
    result = json.dumps(checks(opts.campaign.resolve(), opts.chromium), indent=2) + "\n"
    if opts.output:
        opts.output.write_text(result, encoding="utf-8")
    print(result, end="")
