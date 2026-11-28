"""Independently verify the audit narratives using the separate wide campaign CSV.

python verify_audit_stories.py audit_stories.json all-pairs.csv campaign.json --output audit_checks.json
Build the CSV with export_applications.py --all-pairs. Only Python's standard library is needed.
"""
import argparse
from collections import Counter
import csv
from decimal import Decimal
import hashlib
import json
from pathlib import Path

OFFERS = {"APPROVE", "COUNTEROFFER"}
ARCHIVED_CSV = "21052a6deff0027672cc140a30ceb39fd3b2a22c9ac5ce45b38fca80be477f60"


def check(condition, message):
    if not condition:
        raise ValueError(message)


def verify(stories, source, summary):
    amount_field = "approved_amount"
    summary_by_id = {row["id"]: row for row in summary["groups"]}
    group_ids = sorted(summary_by_id)
    check(sorted(stories) == group_ids and len(group_ids) == 20, "Group coverage")
    patterns = {g: Counter() for g in group_ids}
    first = {g: {} for g in group_ids}
    counts = {g: Counter() for g in group_ids}
    first_stable = {g: {} for g in group_ids}
    with source.open(encoding="utf-8", newline="") as f:
        reader = csv.reader(f)
        headers = next(reader)
        fields = tuple(field for field in summary["contract"]["outcome_fields"])
        check(len(fields) == 10, "Expected ten policy fields")
        bcols = [headers.index("baseline_" + key) for key in fields]
        ccols = [headers.index("challenger_" + key) for key in fields]
        gi, app = headers.index("comparison_group_id"), headers.index("application_id")
        outcome, amount, reason = (fields.index(k) for k in ("decision_outcome", amount_field, "primary_reason_code"))
        rows = 0
        for row in reader:
            g, applicant = row[gi], row[app]
            check(g == group_ids[rows % len(group_ids)], "Repeated or missing group row")
            check(applicant == f"APP-{rows // len(group_ids) + 1:08d}", "Repeated or missing application")
            rows += 1
            before = tuple(row[i] for i in bcols)
            after = tuple(row[i] for i in ccols)
            a, b, old_offer, new_offer = before[outcome], after[outcome], before[outcome] in OFFERS, after[outcome] in OFFERS
            count = counts[g]
            if a != b:
                key = (a, b, before[reason], after[reason])
                patterns[g][key] += 1
                first[g].setdefault(key, applicant)
            elif before == after:
                count["same"] += 1
                first_stable[g].setdefault("app_id", applicant)
            elif before[amount] != after[amount]:
                count["different_amount"] += 1
                first_stable[g].setdefault("amount_app_id", applicant)
            else:
                count["changed_other"] += 1
                first_stable[g].setdefault("other_app_id", applicant)
            if old_offer and new_offer:
                count["retained_count"] += 1
                count["retained_before_cents"] += int(Decimal(before[amount])*100)
                count["retained_after_cents"] += int(Decimal(after[amount])*100)
            elif new_offer:
                count["gained_cents"] += int(Decimal(after[amount])*100)
            elif old_offer:
                count["lost_cents"] += int(Decimal(before[amount])*100)
    check(rows == 1_000_000, "Incomplete full CSV")
    detail = {}
    for g in group_ids:
        story = stories[g]
        summary_row = summary_by_id[g]
        count = counts[g]
        distribution = patterns[g]
        total = sum(distribution.values())
        seen = {}
        key_fields = ("baseline_decision", "challenger_decision", "baseline_reason", "challenger_reason")
        for record in story["reason_distribution"]:
            key = tuple(record[k] for k in key_fields)
            check(key not in seen and record["count"] == distribution[key], f"{g}: reason count {key}")
            check(record["denominator"] == total and record["app_id"] == first[g][key], f"{g}: reason example")
            seen[key] = record["count"]
        check(seen == dict(distribution), f"{g}: missing recorded explanations")
        ordered = sorted(distribution, key=lambda k: (-distribution[k], k))
        top = tuple(story["driver"][k] for k in key_fields)
        check(top == ordered[0] and story["driver"] == story["reason_distribution"][0], f"{g}: top recorded explanation")
        check(total == summary_row["decision_changed"], f"{g}: decision total")
        for movement, gain in (("gained",True), ("lost",False)):
            filtered = [k for k in ordered if (k[0] in OFFERS) != (k[1] in OFFERS) and (k[1] in OFFERS) == gain]
            subtotal = sum(distribution[k] for k in filtered)
            check(story[movement]["total"] == subtotal == summary_row[movement], f"{g}: {movement} count")
            if filtered:
                record = story[movement]["driver"]
                key = filtered[0]
                check(tuple(record[n] for n in key_fields) == key and record["count"] == distribution[key] and
                      record["app_id"] == first[g][key] and record["denominator"] == subtotal, f"{g}: {movement} example")
            else:
                check(story[movement]["driver"] is None, f"{g}: absent offer movement")
        stable = story["unchanged"]
        check(stable["matched"] == story["matched"] == summary_row["matched"] == 50000, f"{g}: matched")
        check(stable["same_decision"] == 50000 - total and stable["all_fields"] == count["same"], f"{g}: stable")
        check(stable["decision_only"] == count["different_amount"] + count["changed_other"], f"{g}: same decision")
        check(stable["same_decision_changed_amount"] == count["different_amount"], f"{g}: terms")
        check(stable["same_decision_unchanged_amount_other_change"] == count["changed_other"], f"{g}: other changes")
        for field in ("app_id", "amount_app_id", "other_app_id"):
            check(stable[field] == first_stable[g].get(field), f"{g}: {field}")
        dollars = story["principal_bridge"]
        for name in ("gained_cents", "lost_cents", "retained_count", "retained_before_cents", "retained_after_cents"):
            check(dollars[name] == count[name], f"{g}: {name}")
        ret = count["retained_after_cents"] - count["retained_before_cents"]
        net = count["gained_cents"] - count["lost_cents"] + ret
        check(dollars["retained_delta_cents"] == ret and dollars["net_cents"] == net, f"{g}: dollars")
        check(net == int(Decimal(summary_row["delta_amount"])*100), f"{g}: published monetary total")
        detail[g] = {"distinct_reason_pairs":len(distribution), "decisions_changed":total,
                     "same_decision_changed_amount":count["different_amount"], "principal_change_cents":net}
    return {"status":"passed","application_pairs_checked":rows,"comparisons":len(group_ids),
            "recorded_reason_combinations_verified":sum(len(p) for p in patterns.values()),
            "per_group":detail}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stories", type=Path)
    parser.add_argument("full_csv", type=Path)
    parser.add_argument("campaign_summary", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.output.resolve() in {p.resolve() for p in (args.stories,args.full_csv,args.campaign_summary)}:
        parser.error("An output would overwrite an input")
    h = hashlib.sha256()
    with args.full_csv.open("rb") as f:
        for block in iter(lambda:f.read(1024*1024), b""):
            h.update(block)
    check(h.hexdigest() == ARCHIVED_CSV, "The full archived export differs")
    results = verify(json.loads(args.stories.read_bytes()), args.full_csv, json.loads(args.campaign_summary.read_bytes()))
    results["full_csv_sha256"] = h.hexdigest()
    args.output.write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")
    print(f"Verified {results['application_pairs_checked']:,} paired rows and {results['recorded_reason_combinations_verified']} distinct group/reason combinations.")


if __name__ == "__main__":
    main()
