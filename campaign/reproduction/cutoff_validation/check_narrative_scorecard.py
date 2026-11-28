"""Check every published numeric cell against the independently recounted CDS source."""
import argparse
import csv
import json
from collections import Counter
from pathlib import Path

from verify_cutoff_membership import OUTCOMES, SCORECARD_COLUMNS

ROW_KEY = ("level", "comparison", "baseline", "challenger")


def validate_scorecard(scorecard, source, campaign):
    """A balanced swap can preserve every margin, so compare each field in its own cell."""
    source_cells = source["scorecard_by_decision_transition"]
    groups = {g["id"]: g for g in campaign["groups"]}
    if len(groups) != 20 or source_cells.keys() != groups.keys():
        raise ValueError("Comparison identities differ between archived source and campaign")

    expected = {}
    grand = Counter()
    for group, cells in source_cells.items():
        portfolio = Counter()
        if len(cells) != len(OUTCOMES) ** 2:
            raise ValueError(f"{group} has incomplete source decision pairs")
        for baseline in OUTCOMES:
            for challenger in OUTCOMES:
                values = cells[f"{baseline} -> {challenger}"]
                if set(values) != set(SCORECARD_COLUMNS):
                    raise ValueError(f"Incomplete source metrics for {group} {baseline} -> {challenger}")
                if values["matched_application_comparisons"] != groups[group]["transitions"][baseline][challenger]:
                    raise ValueError(f"Original matrix disagrees with source records for {group} {baseline} -> {challenger}")
                expected["decision group", group, baseline, challenger] = values
                portfolio.update(values)
        expected["portfolio", group, "", ""] = portfolio
        grand.update(portfolio)
    expected["campaign", "all 20 comparisons", "", ""] = grand

    levels = Counter()
    visited = set()
    with scorecard.open(encoding="utf-8-sig", newline="") as handle:
        rows = csv.DictReader(handle)
        if tuple(rows.fieldnames or ()) != (*ROW_KEY, *SCORECARD_COLUMNS):
            raise ValueError("Unexpected scorecard header")
        for row in rows:
            key = tuple(row[name] for name in ROW_KEY)
            if key not in expected or key in visited or None in row:
                raise ValueError(f"Unexpected, repeated or malformed row {key}")
            for name in SCORECARD_COLUMNS:
                value = int(row[name])
                if value != expected[key][name]:
                    raise ValueError(f"{key} {name}: source={expected[key][name]}, scorecard={value}")
            visited.add(key)
            levels[key[0]] += 1
    if visited != expected.keys():
        raise ValueError(f"Missing scorecard row(s): {sorted(expected.keys() - visited)}")
    return {
        "result": "pass", "scorecard_rows": dict(levels),
        "numeric_metrics_per_row": len(SCORECARD_COLUMNS),
        "numeric_values_checked": len(visited) * len(SCORECARD_COLUMNS),
        "source_shards": source["shards"], "source_commit": source["cds_commit"],
        "source_manifest_sha256": source["source_manifest_sha256"],
        "policy_snapshot_sha256": source["policy_snapshot_sha256"],
        "check": "Every measure in each decision pair and its portfolio and campaign totals reconciled to the pinned original application records and policy parameters."
    }


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("scorecard", type=Path)
    cli.add_argument("raw_counts", type=Path)
    cli.add_argument("campaign_summary", type=Path)
    args = cli.parse_args()
    result = validate_scorecard(args.scorecard, json.loads(args.raw_counts.read_bytes()),
                                json.loads(args.campaign_summary.read_bytes()))
    print(json.dumps(result, indent=2))
