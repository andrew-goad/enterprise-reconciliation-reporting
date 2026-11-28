"""Reconstruct recorded primary explanations for paired CDS decisions.

Python 3.10+, standard library. The input is the CDS checkout at ebd2b8e57f26.
Run: python build_audit_stories.py ../cds-source --output results/audit_stories.json
The optional --phrases output holds the same reason-code dictionary used by the page.
"""
import argparse
from collections import Counter
from dataclasses import dataclass, field
from decimal import Decimal
import gzip
import hashlib
import json
from pathlib import Path

MANIFEST_SHA = "f75d8c848d1a285844d796d293eb7ae3b44bcbd8442d0d3282329332d07dc934"
OFFER = {"APPROVE", "COUNTEROFFER"}
# Plain-language labels for the primary codes actually present in the published archive.
# Module 2 SQL section 10 assigns these internal codes after final decision resolution.
PHRASES = {
    "APPROVED_AS_REQUESTED": "approved the amount requested",
    "COUNTEROFFER_AFFORDABILITY_ADJUSTMENT": "recorded affordability as the reason for a counteroffer",
    "COUNTEROFFER_ELEVATED_SYNTHETIC_RISK": "offered a different amount, citing elevated modeled risk",
    "COUNTEROFFER_EXPECTED_LOSS_LIMIT": "made a counteroffer, citing a limit on modeled expected loss",
    "COUNTEROFFER_PRODUCT_EXPOSURE_LIMIT": "made a counteroffer, citing the product’s lending limit",
    "MANUAL_REVIEW_BORDERLINE_PROFILE": "sent a borderline application for review",
    "MANUAL_REVIEW_DTI_REVIEW": "referred the application for review of debt relative to income",
    "MANUAL_REVIEW_FAILED_COUNTEROFFER": "sent the application for review after a counteroffer failed its feasibility check",
    "MANUAL_REVIEW_SEVERE_REQUESTED_STRUCTURE": "sent the requested loan terms for review after flagging them as severely strained",
    "MANUAL_REVIEW_SYNTHETIC_RISK_REVIEW": "sent the application for review of its modeled risk",
    "POLICY_STOP_BANKRUPTCY": "declined the application under the bankruptcy rule",
    "POLICY_STOP_FAILED_COUNTEROFFER": "declined the application after a counteroffer failed its feasibility check",
    "POLICY_STOP_MAJOR_DEROGATORY": "declined the application under the rule for a major adverse credit event",
    "POLICY_STOP_SEVERE_DELINQUENCY": "declined the application under the severe-delinquency rule",
    "POLICY_STOP_SEVERE_DTI": "declined the application under the rule for high debt relative to income",
    "POLICY_STOP_SEVERE_SYNTHETIC_RISK": "declined the application under the severe modeled-risk rule",
}


def check(condition, message):
    if not condition:
        raise ValueError(message)


@dataclass
class Reasons:
    changes: Counter = field(default_factory=Counter)
    first: dict = field(default_factory=dict)
    money: Counter = field(default_factory=Counter)
    matched: int = 0
    unchanged: int = 0
    other_change: int = 0
    amount_change: int = 0
    unchanged_id: str | None = None
    amount_id: str | None = None
    other_id: str | None = None


def read_groups(cds):
    source = cds / "site/data/full"
    raw = (source / "manifest.json").read_bytes()
    check(hashlib.sha256(raw).hexdigest() == MANIFEST_SHA, "Unrecognized source manifest")
    manifest = json.loads(raw)
    fields = manifest["outcomeFields"]
    decision, primary, amount = (fields.index(f) for f in ("outcome", "primary", "approved"))
    groups = manifest["groups"]
    states = {key: Reasons() for key in sorted(groups)}
    pairs = []
    for key, (a, b) in sorted(groups.items()):
        check(manifest["runSource"][a] == manifest["runSource"][b], f"{key} has a source mismatch")
        pairs.append((a, b, states[key]))
    expected = 1
    for spec in manifest["shards"]:
        raw = (source / spec["file"]).read_bytes()
        check(hashlib.sha256(raw).hexdigest() == spec["sha256"], f"Unexpected shard {spec['file']}")
        data = json.loads(gzip.decompress(raw))
        check(data["first"] == spec["first"] == expected, "Application sequence differs")
        words = data["words"]
        for seq, (_, _, values, refs) in enumerate(data["rows"], expected):
            app_id = f"APP-{seq:08d}"
            decoded = [(words[row[decision]], words[row[primary]]) for row in values]
            # Store exact cents per distinct outcome. An unoffered application contributes no principal.
            cents = []
            for row, (decision_name, _) in zip(values, decoded):
                if decision_name in OFFER:
                    value = Decimal(str(row[amount])) * 100
                    check(value >= 0 and value == int(value), f"{app_id} has an invalid offered amount")
                    cents.append(int(value))
                else:
                    check(row[amount] in (None, 0), f"{app_id} has principal without an offer")
                    cents.append(0)
            for a, b, state in pairs:
                state.matched += 1
                lref, rref = refs[a], refs[b]
                old, new = decoded[lref], decoded[rref]
                left, right = values[lref], values[rref]
                had_offer, has_offer = old[0] in OFFER, new[0] in OFFER
                if had_offer and has_offer:
                    state.money["both_count"] += 1
                    state.money["both_before"] += cents[lref]
                    state.money["both_after"] += cents[rref]
                elif has_offer:
                    state.money["gained"] += cents[rref]
                elif had_offer:
                    state.money["lost"] += cents[lref]
                if old[0] != new[0]:
                    key = (old[0], new[0], old[1], new[1])
                    state.changes[key] += 1
                    state.first.setdefault(key, app_id)
                elif left == right:
                    state.unchanged += 1
                    if state.unchanged_id is None:
                        state.unchanged_id = app_id
                else:
                    state.other_change += 1
                    if left[amount] != right[amount]:
                        state.amount_change += 1
                        if state.amount_id is None:
                            state.amount_id = app_id
                    elif state.other_id is None:
                        state.other_id = app_id
        expected += len(data["rows"])
        check(expected == spec["last"] + 1, "Incomplete shard")
    check(expected == manifest["applications"] + 1, "Application coverage differs")
    return states


def describe_pattern(patterns, first, denominator):
    ranked = sorted(patterns, key=lambda item: (-patterns[item], item))
    rows = []
    for key in ranked:
        before, after, old_reason, new_reason = key
        rows.append({
            "baseline_decision": before, "challenger_decision": after,
            "baseline_reason": old_reason, "challenger_reason": new_reason,
            "count": patterns[key], "denominator": denominator, "app_id": first[key],
        })
    return rows


def offer_story(rows, gained):
    subset = [row for row in rows if (row["baseline_decision"] in OFFER) != (row["challenger_decision"] in OFFER)
              and (row["challenger_decision"] in OFFER) == gained]
    total = sum(row["count"] for row in subset)
    if not total:
        return {"total": 0, "driver": None}
    # rows is sorted by descending count followed by the four recorded fields.
    return {"total": total, "driver": {**subset[0], "denominator": total}}


def summarize(state):
    changed = state.changes.total()
    n = state.matched
    check(n == 50000 and changed + state.unchanged + state.other_change == n, "Population does not reconcile")
    rows = describe_pattern(state.changes, state.first, changed)
    driver = rows[0]
    left = PHRASES[driver["baseline_reason"]]
    right = PHRASES[driver["challenger_reason"]]
    count = driver["count"]
    if driver["baseline_reason"] == "MANUAL_REVIEW_FAILED_COUNTEROFFER" and driver["challenger_reason"] == "POLICY_STOP_FAILED_COUNTEROFFER":
        explanation = (f"All {count:,} changed decisions carried the same recorded explanation. "
                       "A counteroffer failed its feasibility check under both policies. The baseline sent the case to a reviewer. "
                       "The challenger issued a decline.")
        check(count == changed, "Text requires complete coverage")
    else:
        explanation = (f"The most frequent pair of recorded reasons accounted for {count:,} of {changed:,} changed decisions "
                       f"({count / changed:.1%}). In those cases the baseline {left}. The challenger {right}.")
    if state.other_change:
        amount_note = (
            f"The offer amount changed for {state.amount_change:,} of them."
            if state.amount_change else "Every one of those applications kept the same offered amount."
        )
        stable_text = (
            f"{n-changed:,} applications kept the same decision. Among them, {state.other_change:,} "
            f"changed on another recorded field. {amount_note} "
            f"All ten outputs stayed the same for {state.unchanged:,} applications."
        )
    else:
        stable_text = (
            f"The other {state.unchanged:,} applications kept the same decision, terms and recorded reasons. "
            "All ten recorded outputs agree for those applications."
        )
    retained_net = state.money["both_after"] - state.money["both_before"]
    net = state.money["gained"] - state.money["lost"] + retained_net
    def millions(cents):
        return f"${abs(cents) / 100_000_000:,.2f} million"
    if not state.money["gained"] and not state.money["lost"] and not retained_net:
        bridge_text = (
            f"Both strategies made offers to the same {state.money['both_count']:,} applicants. "
            "There was no change in total principal offered."
        )
    else:
        bridge_text = (
            f"New offers added {millions(state.money['gained'])}. Lost offers removed {millions(state.money['lost'])}. "
            f"For the {state.money['both_count']:,} applicants with offers under both policies, "
            + (f"total principal {'rose' if retained_net > 0 else 'fell'} by {millions(retained_net)}. "
               if retained_net else "total principal held steady. ")
            + f"Together those movements {'raised' if net > 0 else 'reduced'} total principal by {millions(net)}."
        )
    return {
        "principal_bridge": {
            "gained_cents": state.money["gained"], "lost_cents": state.money["lost"],
            "retained_count": state.money["both_count"], "retained_before_cents": state.money["both_before"],
            "retained_after_cents": state.money["both_after"], "retained_delta_cents": retained_net,
            "net_cents": net, "explanation": bridge_text,
        },
        "matched": n,
        "recorded_explanation": explanation,
        "unchanged_explanation": stable_text,
        "driver": driver,
        "unchanged": {
            "matched": n, "same_decision": n - changed, "decision_only": state.other_change,
            "all_fields": state.unchanged, "app_id": state.unchanged_id,
            "same_decision_changed_amount": state.amount_change, "amount_app_id": state.amount_id,
            "same_decision_unchanged_amount_other_change": state.other_change - state.amount_change,
            "other_app_id": state.other_id,
        },
        "gained": offer_story(rows, True),
        "lost": offer_story(rows, False),
        "reason_distribution": rows,
    }


def write_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    content = json.dumps(value, ensure_ascii=False, indent=2) + "\n"
    path.write_text(content, encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("cds", type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--phrases", type=Path)
    args = parser.parse_args()
    for target in (args.output, args.phrases):
        if target and target.resolve().is_relative_to(args.cds.resolve()):
            parser.error("Choose an output path outside the input repository")
    if args.phrases and args.phrases.resolve() == args.output.resolve():
        parser.error("Choose distinct outputs")
    states = read_groups(args.cds)
    summaries = {group: summarize(state) for group, state in states.items()}
    write_json(args.output, summaries)
    if args.phrases:
        write_json(args.phrases, PHRASES)


if __name__ == "__main__":
    main()
