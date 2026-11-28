"""Reconstruct each baseline/challenger decision cell from the original CDS application shards.

Python 3.10+ and the standard library. See --help for input and output paths.
Representatives are the first application in the most frequent primary reason pair.
Ties use ascending code order. Monetary measures use exact cents.
"""
import argparse
from collections import Counter
import csv
from dataclasses import dataclass, field
from decimal import Decimal
import gzip
import hashlib
import json
import os
from pathlib import Path
import tempfile

PINNED_MANIFEST = "f75d8c848d1a285844d796d293eb7ae3b44bcbd8442d0d3282329332d07dc934"
DECISIONS = ("APPROVE", "COUNTEROFFER", "MANUAL_REVIEW", "DECLINE")
OFFER = {"APPROVE", "COUNTEROFFER"}
DECISION_NAMES = dict(zip(DECISIONS, ("approval", "counteroffer", "manual review", "decline")))
PRODUCT_NAMES = {
    "AUTO_LOAN": "auto loans", "HELOC": "home equity lines of credit",
    "MORTGAGE": "mortgages", "REVOLVING_LINE": "revolving lines of credit",
    "UNSECURED_PERSONAL_LOAN": "unsecured personal loans",
}
REASON_LABELS = {
    "APPROVED_AS_REQUESTED": "approval as requested",
    "COUNTEROFFER_AFFORDABILITY_ADJUSTMENT": "an affordability adjustment",
    "COUNTEROFFER_ELEVATED_SYNTHETIC_RISK": "elevated modeled risk",
    "COUNTEROFFER_EXPECTED_LOSS_LIMIT": "a limit on modeled loss",
    "COUNTEROFFER_PRODUCT_EXPOSURE_LIMIT": "the product’s lending limit",
    "MANUAL_REVIEW_BORDERLINE_PROFILE": "a borderline profile",
    "MANUAL_REVIEW_DTI_REVIEW": "debt relative to income",
    "MANUAL_REVIEW_FAILED_COUNTEROFFER": "a failed counteroffer",
    "MANUAL_REVIEW_SEVERE_REQUESTED_STRUCTURE": "strained requested loan terms",
    "MANUAL_REVIEW_SYNTHETIC_RISK_REVIEW": "a review of modeled risk",
    "POLICY_STOP_BANKRUPTCY": "the bankruptcy rule",
    "POLICY_STOP_FAILED_COUNTEROFFER": "a failed counteroffer",
    "POLICY_STOP_MAJOR_DEROGATORY": "a major adverse credit event",
    "POLICY_STOP_SEVERE_DELINQUENCY": "severe delinquency",
    "POLICY_STOP_SEVERE_DTI": "high debt relative to income",
    "POLICY_STOP_SEVERE_SYNTHETIC_RISK": "severe modeled risk",
}
FIELDS = {
    "outcome": "decision_outcome", "approved": "approved_amount",
    "approvedEL": "approved_expected_loss_amount", "payment": "approved_monthly_payment_proxy",
    "pti": "approved_payment_to_income_ratio", "primary": "primary_reason_code",
    "secondary": "secondary_reason_code", "tertiary": "tertiary_reason_code",
    "path": "decision_path", "resolution": "decision_resolution_source",
}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def displayed_money(cents):
    if cents % 100 == 0:
        return f"${cents//100:,}"
    return f"${Decimal(cents)/100:,.2f}"


@dataclass
class Cell:
    count: int = 0
    different: int = 0
    baseline_cents: int = 0
    challenger_cents: int = 0
    increased: int = 0
    decreased: int = 0
    field_counts: list = field(default_factory=lambda: [0] * len(FIELDS))
    reason_counts: Counter = field(default_factory=Counter)
    products: Counter = field(default_factory=Counter)
    first_cases: dict = field(default_factory=dict)

    def observe(self, before, after, old_cents, new_cents, reason_pair, product, seq):
        self.count += 1
        self.reason_counts[reason_pair] += 1
        self.first_cases.setdefault(reason_pair, seq)
        self.products[product] += 1
        self.baseline_cents += old_cents
        self.challenger_cents += new_cents
        self.increased += new_cents > old_cents
        self.decreased += new_cents < old_cents
        if before != after:
            self.different += 1
            for i, (left, right) in enumerate(zip(before, after)):
                self.field_counts[i] += left != right


def prepare(cds):
    folder = cds / "site" / "data" / "full"
    raw_manifest = (folder / "manifest.json").read_bytes()
    require(hashlib.sha256(raw_manifest).hexdigest() == PINNED_MANIFEST, "Unexpected archive manifest")
    m = json.loads(raw_manifest)
    require(list(FIELDS) == m["outcomeFields"], "Unexpected published output fields")
    product_index = m["sourceFields"].index("product")
    groups = {}
    pairs = []
    for group, (a, b) in sorted(m["groups"].items()):
        src = m["runSource"][a]
        require(src == m["runSource"][b], f"{group}: Different input populations")
        group_counts = {(old,new):Cell() for old in DECISIONS for new in DECISIONS}
        groups[group] = group_counts
        pairs.append((a, b, src, group_counts))

    first = 1
    for spec in m["shards"]:
        packed = (folder / spec["file"]).read_bytes()
        require(hashlib.sha256(packed).hexdigest() == spec["sha256"], f"Changed shard {spec['file']}")
        shard = json.loads(gzip.decompress(packed), parse_float=Decimal)
        require(shard["first"] == spec["first"] == first and len(shard["rows"]) == spec["last"]-first+1,
                f"Unexpected application range in {spec['file']}")
        words = shard["words"]
        for seq, (profiles, source_refs, outcomes, outcome_refs) in enumerate(shard["rows"], first):
            products = [words[row[product_index]] for row in profiles]
            decoded = []
            for row in outcomes:
                decision = words[row[0]]
                primary = words[row[5]]
                if decision in OFFER:
                    cents = row[1] * 100
                    require(cents > 0 and cents == int(cents), f"Invalid offered amount, application {seq}")
                else:
                    require(row[1] in (None, 0), f"Non-offer carries principal, application {seq}")
                    cents = 0
                decoded.append((decision, primary, int(cents)))
            for a, b, src, cell_map in pairs:
                oi, ni = outcome_refs[a], outcome_refs[b]
                od, opr, oc = decoded[oi]
                nd, npr, nc = decoded[ni]
                cell_map[od,nd].observe(outcomes[oi], outcomes[ni], oc, nc, (opr, npr),
                                        products[source_refs[src]], seq)
        first = spec["last"] + 1
    require(first-1 == m["applications"], "Incomplete application archive")
    return groups


def scope_text(before, after, cell, baseline_n, portfolio_n):
    n = cell.count
    left, right = DECISION_NAMES[before], DECISION_NAMES[after]
    if not baseline_n:
        return f"The baseline had no applications in the {left} group. This pairing contains no observations."
    if not n:
        return f"None of the {baseline_n:,} applications in the baseline {left} group moved to the challenger {right} group." if before != after else f"None of the {baseline_n:,} applications in the baseline {left} group kept that decision."
    if before == after:
        return (f"{n:,} of the {baseline_n:,} applications in the baseline {left} group kept that decision "
                f"({n/baseline_n:.1%}). All ten recorded outputs stayed the same for {n-cell.different:,}.")
    return (f"{n:,} of the {baseline_n:,} applications in the baseline {left} group moved to the challenger "
            f"{right} group ({n/baseline_n:.1%}). They made up {n/portfolio_n:.1%} of this comparison.")


def terms_text(before, after, cell):
    n = cell.count
    if before in OFFER and after not in OFFER:
        return (f"All {n:,} lost a simulated offer. Their baseline offers totaled "
                f"{displayed_money(cell.baseline_cents)}. The challenger offered no principal to this group.")
    if before not in OFFER and after in OFFER:
        return (f"All {n:,} gained a simulated offer. The challenger offered them "
                f"{displayed_money(cell.challenger_cents)} in total.")
    if before not in OFFER:
        if cell.field_counts[1]:
            return (f"Neither policy extended an offer. The stored amount changed between missing and zero "
                    f"for {cell.field_counts[1]:,} applications. Offered principal stayed at $0.")
        return "Neither policy extended an offer in this group. Offered principal stayed at $0."
    changed = cell.increased + cell.decreased
    if not changed:
        return (f"All {n:,} retained the same offered amount. Principal totaled "
                f"{displayed_money(cell.baseline_cents)} under each policy.")
    delta = cell.challenger_cents - cell.baseline_cents
    movement = (f"Total offered principal {'rose' if delta>0 else 'fell'} by {displayed_money(abs(delta))}."
                if delta else "The increases and decreases offset exactly in total.")
    if changed == cell.increased or changed == cell.decreased:
        direction = "larger" if cell.increased else "smaller"
        if changed == n:
            return f"Every applicant in this group received a {direction} offer. {movement}"
        return f"{changed:,} applicants received {direction} offers. The other {n-changed:,} kept the same amount. {movement}"
    return (f"The offered amount rose on {cell.increased:,} applications, fell on {cell.decreased:,}, "
            f"and stayed the same on {n-changed:,}. {movement}")


def describe_reasons(cell, reason, phrases):
    pair = (reason["baseline"], reason["challenger"])
    old, new = [phrases[key] for key in pair]
    quantity = f"{reason['count']:,} of {cell.count:,} applications"
    position = ("One of the most frequent recorded patterns covered" if reason["tied_patterns"]>1
                else "The most frequent recorded pattern covered")
    if pair[0] == pair[1]:
        return (f"{position} {quantity} ({reason['count']/cell.count:.1%}). Both policies {old}.")
    return (f"{position} {quantity} ({reason['count']/cell.count:.1%}). The baseline {old}. The challenger {new}.")


def summarize_group(cells, phrases):
    portfolio_n = sum(c.count for c in cells.values())
    require(portfolio_n == 50_000, "Unexpected paired population")
    products = Counter()
    for c in cells.values():
        products.update(c.products)
    summary = {}
    for before in DECISIONS:
        row = {after:cells[before,after] for after in DECISIONS}
        baseline_n = sum(c.count for c in row.values())
        row_products = Counter()
        for c in row.values():
            row_products.update(c.products)
        summary[before] = {}
        for after, cell in row.items():
            n = cell.count
            patterns = []
            reason = product = terms = reason_story = concentration = None
            if n:
                for (a,b), count in sorted(cell.reason_counts.items(),key=lambda item:(-item[1],item[0])):
                    patterns.append(dict(baseline=a, challenger=b, count=count, app_id=f"APP-{cell.first_cases[(a,b)]:08d}"))
                reason = dict(patterns[0], tied_patterns=sum(pattern["count"] == patterns[0]["count"] for pattern in patterns))
                reason_story = describe_reasons(cell, reason, phrases)
                destinations = Counter()
                for pattern in patterns:
                    destinations[pattern["challenger"]] += pattern["count"]
                if before != after and len(destinations) == 2:
                    (first_name,first_count),(other_name,other_count) = sorted(destinations.items(),key=lambda item:(-item[1],item[0]))
                    reason_story += (f" Across this group the challenger cited {REASON_LABELS[first_name]} in "
                                     f"{first_count:,} cases and {REASON_LABELS[other_name]} in the other {other_count:,}.")
                top = max(cell.products.values())
                tied_products = sorted(p for p, v in cell.products.items() if v == top)
                p = tied_products[0]
                product = dict(code=p, count=top, baseline_count=row_products[p], portfolio_count=products[p],
                               tied_products=len(tied_products))
                lead = "tied for the largest share" if len(tied_products)>1 else "the largest share"
                if len(cell.products)==1:
                    product_text = f"All {n:,} applications were for {PRODUCT_NAMES[p]}."
                else:
                    product_text = f"{PRODUCT_NAMES[p].capitalize()} accounted for {top:,} of {n:,} applications ({top/n:.1%}), {lead}."
                concentration = (f"{product_text} Of the {row_products[p]:,} baseline {DECISION_NAMES[before]} "
                                 f"applications for that product, {top:,} fell into this group ({top/row_products[p]:.1%}).")
                terms = terms_text(before, after, cell)
            summary[before][after] = dict(
                count=n, baseline_count=baseline_n, portfolio_count=portfolio_n, any_output_changed=cell.different,
                amount_changed=cell.field_counts[1], offered_principal_changed=cell.increased+cell.decreased,
                principal_increased=cell.increased, principal_decreased=cell.decreased,
                baseline_offers=n if before in OFFER else 0, challenger_offers=n if after in OFFER else 0,
                baseline_cents=cell.baseline_cents, challenger_cents=cell.challenger_cents,
                delta_cents=cell.challenger_cents-cell.baseline_cents,
                field_counts=dict(zip(FIELDS.values(),cell.field_counts)), leading_reason=reason,
                pattern_count=len(patterns), reason_patterns=patterns,
                leading_product=product, example_id=reason["app_id"] if reason else None,
                narrative=dict(scope=scope_text(before,after,cell,baseline_n,portfolio_n),
                               terms=terms, reasons=reason_story, product=concentration),
            )
    return summary


def csv_rows(stories):
    for group, groups in stories.items():
        for baseline,row in groups.items():
            for challenger,x in row.items():
                flat = {k:v for k,v in x.items() if k not in ("field_counts","leading_reason","leading_product","narrative","reason_patterns")}
                reason, product = x["leading_reason"] or {}, x["leading_product"] or {}
                yield dict(comparison=group, baseline=baseline, challenger=challenger, **flat,
                           leading_baseline_reason=reason.get("baseline"), leading_challenger_reason=reason.get("challenger"),
                           leading_reason_count=reason.get("count"), tied_reason_patterns=reason.get("tied_patterns"),
                           leading_product=product.get("code"), product_count=product.get("count"),
                           product_baseline_count=product.get("baseline_count"), product_portfolio_count=product.get("portfolio_count"),
                           tied_product_counts=product.get("tied_products"),
                           **{f"changed_{k}":v for k,v in x["field_counts"].items()}, **x["narrative"])


def write_results(json_path, csv_path, stories):
    # Stage both complete outputs before replacing either destination.
    staged = []
    try:
        for target, encoding in [(json_path,"utf-8"), (csv_path,"utf-8-sig")]:
            target.parent.mkdir(parents=True,exist_ok=True)
            with tempfile.NamedTemporaryFile("w",encoding=encoding,newline="",dir=target.parent,delete=False) as out:
                staged.append((Path(out.name), target))
                if target == json_path:
                    json.dump(stories,out,ensure_ascii=False,indent=2)
                    out.write("\n")
                else:
                    records = list(csv_rows(stories))
                    writer = csv.DictWriter(out, fieldnames=records[0])
                    writer.writeheader()
                    writer.writerows(records)
        for stage, target in staged:
            os.replace(stage,target)
    finally:
        for stage,_ in staged:
            stage.unlink(missing_ok=True)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("cds", type=Path, help="Pinned credit_decisioning_strategy checkout")
    p.add_argument("--phrases", required=True, type=Path, help="Reason code translations (reason_phrases.json)")
    p.add_argument("--json", required=True, type=Path, help="Output file for all portfolio decision pairings")
    p.add_argument("--csv", required=True, type=Path, help="Output file for one row per portfolio decision pairing")
    args = p.parse_args()
    json_path = args.json.resolve()
    csv_path = args.csv.resolve()
    inputs = {args.phrases.resolve(), Path(__file__).resolve()}
    for path in (json_path,csv_path):
        if path.is_relative_to(args.cds.resolve()) or path in inputs:
            p.error("Choose output paths outside the CDS checkout and separate from your implementation and reason dictionary.")
        if path.exists() and not path.is_file():
            p.error(f"A file destination is required: {path}")
    if json_path == csv_path:
        p.error("JSON and CSV output require different destinations.")
    phrases = json.loads(args.phrases.read_text(encoding="utf-8"))
    states = prepare(args.cds)
    result = {key:summarize_group(state,phrases) for key,state in states.items()}
    write_results(json_path,csv_path,result)
    print(f"Wrote {len(result)} portfolios and {sum(len(row) for group in result.values() for row in group.values())} transition cells.")


if __name__ == "__main__":
    main()
