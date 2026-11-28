"""Independently check decision-cell findings from the sealed wide export and original product profiles.

Usage: python verify_decision_groups.py decision_groups.json all-pairs.csv CDS_CHECKOUT --output validation.json
By default the adjacent Decision_Group_Scorecard.csv is also checked. Regenerate all-pairs.csv with export_applications.py --all-pairs. Python 3.10+, standard library only.
"""
import argparse
import csv
from collections import Counter
from copy import deepcopy
from decimal import Decimal
import gzip
import hashlib
import json
import re
from pathlib import Path

CSV_DIGEST = "21052a6deff0027672cc140a30ceb39fd3b2a22c9ac5ce45b38fca80be477f60"
MANIFEST_DIGEST = "f75d8c848d1a285844d796d293eb7ae3b44bcbd8442d0d3282329332d07dc934"
OFFERS = {"APPROVE", "COUNTEROFFER"}
CATEGORIES = ("APPROVE", "COUNTEROFFER", "MANUAL_REVIEW", "DECLINE")
FIELDS = ("decision_outcome", "approved_amount", "approved_expected_loss_amount",
          "approved_monthly_payment_proxy", "approved_payment_to_income_ratio", "primary_reason_code",
          "secondary_reason_code", "tertiary_reason_code", "decision_path", "decision_resolution_source")


def check(condition, message):
    if not condition:
        raise ValueError(message)


def sha(path):
    digest = hashlib.sha256()
    with path.open("rb") as data:
        for block in iter(lambda: data.read(1024*1024), b""):
            digest.update(block)
    return digest.hexdigest()


def product_inputs(checkout):
    full = checkout / "site/data/full"
    check(sha(full / "manifest.json") == MANIFEST_DIGEST, "Unrecognized original manifest")
    manifest = json.loads((full / "manifest.json").read_bytes())
    src_col = manifest["sourceFields"].index("product")
    by_run = {run: [None] for run in manifest["sources"]}
    for sref in manifest["shards"]:
        shard_path = full / sref["file"]
        packed = shard_path.read_bytes()
        check(hashlib.sha256(packed).hexdigest() == sref["sha256"], f"Changed original product shard {sref['file']}")
        raw = json.loads(gzip.decompress(packed))
        for index, run in enumerate(manifest["sources"]):
            target = by_run[run]
            check(len(target) == raw["first"], f"Missing source row {run} {raw['first']}")
            for profiles, choices, _, _ in raw["rows"]:
                target.append(raw["words"][profiles[choices[index]][src_col]])
    check(all(len(v)==50001 for v in by_run.values()), "Expected 50,000 product profiles for each source")
    sources = {group: manifest["sources"][manifest["runSource"][pair[0]]] for group,pair in manifest["groups"].items()}
    return by_run, sources


def cell():
    return {"totals":Counter(), "changes":Counter(), "reason":Counter(), "product":Counter(), "example":{}}


def cents(amount, is_offer):
    if not is_offer:
        check(amount == "" or Decimal(amount) == 0, "Unexpected principal for no offer")
        return 0
    d = Decimal(amount) * 100
    check(d == d.to_integral_value(), "Unexpected fractional cent")
    return int(d)


def build_expected(wide, checkout):
    check(sha(wide)==CSV_DIGEST, "Unrecognized full CSV. Use the pinned CDS export.")
    products, sources = product_inputs(checkout)
    groups = sorted(sources)
    cells = {(g,a,b):cell() for g in groups for a in CATEGORIES for b in CATEGORIES}
    row_totals, group_totals, row_products, group_products = Counter(), Counter(), Counter(), Counter()
    with wide.open(encoding="utf-8-sig",newline="") as f:
        reader=csv.reader(f)
        hdr=next(reader)
        l = [hdr.index("baseline_"+x) for x in FIELDS]
        r = [hdr.index("challenger_"+x) for x in FIELDS]
        gi, si, ai = (hdr.index(n) for n in ("comparison_group_id","module1_run_id","application_id"))
        for i,row in enumerate(reader):
            g,source,app = row[gi], row[si], row[ai]
            num=i//len(groups)+1
            check(g == groups[i%len(groups)] and app==f"APP-{num:08d}" and source==sources[g], f"Source or identity disagrees on row {i+1}")
            a,b = row[l[0]], row[r[0]]
            rec = cells[g,a,b]
            total = rec["totals"]
            product = products[source][num]
            row_totals[g,a] += 1
            group_totals[g] += 1
            row_products[g,a,product] += 1
            group_products[g,product] += 1
            rec["product"][product] += 1
            before,after = row[l[1]],row[r[1]]
            t1,t2 = cents(before,a in OFFERS),cents(after,b in OFFERS)
            total["baseline_cents"] += t1
            total["challenger_cents"] += t2
            total["count"] += 1
            total["principal_increased"] += int(t2>t1)
            total["principal_decreased"] += int(t2<t1)
            total["baseline_offers"] += int(a in OFFERS)
            total["challenger_offers"] += int(b in OFFERS)
            total["amount_changed"] += int(before!=after)
            changed = [FIELDS[k] for k in range(len(l)) if row[l[k]]!=row[r[k]]]
            total["any_output_changed"] += bool(changed)
            rec["changes"].update(changed)
            pair = (row[l[5]],row[r[5]])
            rec["reason"][pair] += 1
            rec["example"].setdefault(pair,(app,product,before,after))
    check(set(group_totals.values())=={50000} and len(group_totals)==20,"Incomplete group coverage")
    return cells, row_totals, group_totals, row_products, group_products


def verify(distribution, expected):
    cells,row_totals,group_totals,row_products,group_products=expected
    check(set(distribution)==set(group_totals), "Comparison coverage differs")
    populated,diagonal,fields_checked,patterns_checked=0,0,0,0
    features={}
    def percentages(text):
        return re.findall(r"[0-9]+[.][0-9]+%", text)
    for g in group_totals:
        check(set(distribution[g])==set(CATEGORIES),f"{g} baseline categories")
        for a in CATEGORIES:
            check(set(distribution[g][a])==set(CATEGORIES),f"{g} {a} challenger categories")
            for b in CATEGORIES:
                result=distribution[g][a][b]
                rec=cells[g,a,b]
                totals=rec["totals"]
                tag=f"{g} {a} to {b}"
                def eq(label,got,want):
                    check(got==want,f"{tag}, {label}: published {got!r} != independently counted {want!r}")
                for name in ("count","any_output_changed","amount_changed","principal_increased","principal_decreased",
                             "baseline_offers","challenger_offers","baseline_cents","challenger_cents"):
                    eq(name,result[name],totals[name])
                eq("delta_cents",result["delta_cents"],totals["challenger_cents"]-totals["baseline_cents"])
                eq("offered_principal_changed",result["offered_principal_changed"],totals["principal_increased"]+totals["principal_decreased"])
                eq("portfolio_count",result["portfolio_count"],group_totals[g])
                eq("baseline_count",result["baseline_count"],row_totals[g,a])
                eq("field_counts",result["field_counts"],{key:rec["changes"][key] for key in FIELDS})
                fields_checked+=len(FIELDS)
                n=totals["count"]
                prose=result["narrative"]
                scope_pct = [] if n==0 else [f"{n/row_totals[g,a]:.1%}"]
                if n and a!=b:
                    scope_pct.append(f"{n/group_totals[g]:.1%}")
                eq("scope percentages",percentages(prose["scope"]),scope_pct)
                all_patterns=[{"baseline":old,"challenger":new,"count":count,"app_id":rec["example"][old,new][0]}
                              for (old,new),count in sorted(rec["reason"].items(),key=lambda item:(-item[1],item[0]))]
                eq("all recorded patterns and case IDs",result["reason_patterns"],all_patterns)
                eq("pattern_count",result["pattern_count"],len(all_patterns))
                patterns_checked+=len(all_patterns)
                if n==0:
                    for part in ("terms","reasons","product"):
                        eq("empty narrative "+part,prose[part],None)
                    eq("empty example",result["example_id"],None)
                    eq("leading_reason",result["leading_reason"],None)
                    eq("leading_product",result["leading_product"],None)
                    continue
                populated+=1
                diagonal+=(a==b)
                reasons=rec["reason"]
                mx=max(reasons.values())
                ties=sorted(reason for reason,count in reasons.items() if count==mx)
                rr=ties[0]
                app,prod,old_amount,new_amount=rec["example"][rr]
                lead=result["leading_reason"]
                for field,want in (("baseline",rr[0]),("challenger",rr[1]),("count",mx),("app_id",app),("tied_patterns",len(ties))):
                    eq("leading_reason."+field,lead[field],want)
                prods=rec["product"]
                most=max(prods.values())
                tied=sorted(prod for prod,cnt in prods.items() if cnt==most)
                top=tied[0]
                pl=result["leading_product"]
                eq("narrative/example ID", result["example_id"], app)
                eq("narrative reason percentage",percentages(prose["reasons"]),[f"{mx/n:.1%}"])
                eq("narrative product fractions",percentages(prose["product"]),([f"{most/n:.1%}"] if len(prods)>1 else [])+[f"{most/row_products[g,a,top]:.1%}"])
                destination_reasons=Counter()
                for (_,new_reason),number in reasons.items():
                    destination_reasons[new_reason]+=number
                if a!=b and len(destination_reasons)==2:
                    discovered=re.findall(r" in ([0-9,]+) cases and .* in the other ([0-9,]+)[.]",prose["reasons"])
                    want_counts=tuple(f"{v:,}" for v in sorted(destination_reasons.values(), reverse=True))
                    eq("two challenger reason counts",discovered,[want_counts])
                eq("narrative reason count", f"{mx:,} of {n:,} applications" in prose["reasons"], True)
                matches=re.findall(r"\$([0-9,]+(?:\.[0-9]+)?)( million)?",prose["terms"])
                want=0
                if a in OFFERS and b not in OFFERS:
                    want=totals["baseline_cents"]
                elif b in OFFERS and a not in OFFERS:
                    want=totals["challenger_cents"]
                elif a in OFFERS and b in OFFERS:
                    if totals["principal_increased"]+totals["principal_decreased"]:
                        want=abs(totals["baseline_cents"]-totals["challenger_cents"])
                    else:
                        want=totals["baseline_cents"]
                check(len(matches)==1 or (want==0 and not matches),f"{tag}: number of monetary claims")
                for value,unit in matches:
                    scaled=Decimal(want) / (100000000 if unit else 100)
                    actual=Decimal(value.replace(",",""))
                    check(scaled==actual,f"{tag}: narrative money {value}{unit} does not represent {want} cents")
                for field,want in (("code",top),("count",most),("baseline_count",row_products[g,a,top]),("portfolio_count",group_products[g,top]),("tied_products",len(tied))):
                    eq("leading_product."+field,pl[field],want)
                if g=="CG02" and (a,b) in (("COUNTEROFFER","MANUAL_REVIEW"),("COUNTEROFFER","COUNTEROFFER")):
                    features[f"{a}_to_{b}"]={"applications":n,"row_denominator":row_totals[g,a],"portfolio_denominator":group_totals[g],
                        "changed":totals["any_output_changed"],"nominal_principal_field_changed":totals["amount_changed"],
                        "offered_principal_increased":totals["principal_increased"],"offered_principal_decreased":totals["principal_decreased"],
                        "before_principal_cents":totals["baseline_cents"],"after_principal_cents":totals["challenger_cents"],
                        "largest_reason":[*rr,mx],"representative_application":[app,prod,old_amount,new_amount],
                        "largest_product":[top,most],"product_baseline_denominator":row_products[g,a,top]}
    return {"status":"passed","applications_by_comparison":sum(group_totals.values()),"decisions_per_side":4,
            "groups_checked":len(group_totals),"matrix_cells_checked":len(cells),"field_counts_checked":fields_checked,
            "populated_cells_and_leading_examples_checked":populated,"populated_same_decision_cells":diagonal,
            "empty_cells_checked":len(cells)-populated,"wide_csv_sha256":CSV_DIGEST,"original_manifest_sha256":MANIFEST_DIGEST,
            "all_recorded_reason_patterns_and_case_ids_checked":patterns_checked,"cg02_examples":features}




def verify_sheet(file, stories):
    """Make sure each downloadable cell scorecard is the same evidence as the interactive exhibit."""
    visited=set()
    with file.open(encoding="utf-8-sig",newline="") as handle:
        for row in csv.DictReader(handle):
            group,left,right=(row[key] for key in ("comparison","baseline","challenger"))
            key=(group,left,right)
            check(key not in visited, f"Repeated spreadsheet cell: {key}")
            visited.add(key)
            s=stories[group][left][right]
            leading=s["leading_reason"] or {}
            product=s["leading_product"] or {}
            expected={
                "pattern_count":s["pattern_count"],"count":s["count"],"baseline_count":s["baseline_count"],"portfolio_count":s["portfolio_count"],
                "any_output_changed":s["any_output_changed"],"amount_changed":s["amount_changed"],
                "offered_principal_changed":s["offered_principal_changed"],"principal_increased":s["principal_increased"],
                "principal_decreased":s["principal_decreased"],"baseline_offers":s["baseline_offers"],
                "challenger_offers":s["challenger_offers"],"baseline_cents":s["baseline_cents"],
                "challenger_cents":s["challenger_cents"],"delta_cents":s["delta_cents"],"example_id":s["example_id"],
                "leading_baseline_reason":leading.get("baseline"),"leading_challenger_reason":leading.get("challenger"),
                "leading_reason_count":leading.get("count"),"tied_reason_patterns":leading.get("tied_patterns"),
                "leading_product":product.get("code"),"product_count":product.get("count"),
                "product_baseline_count":product.get("baseline_count"),"product_portfolio_count":product.get("portfolio_count"),
                "tied_product_counts":product.get("tied_products"),**s["narrative"]}
            expected.update({"changed_"+field:value for field,value in s["field_counts"].items()})
            for name,want in expected.items():
                check(row[name] == ("" if want is None else str(want)),f"Spreadsheet differs for {key}: {name}")
    check(len(visited)==320,"Incomplete decision-group CSV")
    return len(visited)

def negative_controls(stories, expected):
    """Each change is applied to a disposable in-memory copy of a real group result."""
    cases = [
        ("wrong baseline denominator", "COUNTEROFFER", "MANUAL_REVIEW", ("baseline_count",), 50000),
        ("incorrect lost principal total", "COUNTEROFFER", "MANUAL_REVIEW", ("delta_cents",), 0),
        ("an application outside the recorded leading pair", "COUNTEROFFER", "MANUAL_REVIEW", ("leading_reason","app_id"), "APP-00000001"),
        ("missed amount change on a diagonal", "COUNTEROFFER", "COUNTEROFFER", ("field_counts","approved_amount"), 0),
        ("product concentration from another group", "COUNTEROFFER", "MANUAL_REVIEW", ("leading_product","count"), 1476),
        ("unsupported percentage in the recorded explanation", "COUNTEROFFER", "MANUAL_REVIEW", ("narrative","reasons"), "The most frequent reason covered 561 of 1,476 applications (99.0%)."),
        ("fictitious application in a zero cell", "APPROVE", "DECLINE", ("count",), 1)
    ]
    rejected = []
    for label, a, b, key_path, value in cases:
        changed = deepcopy(stories)
        node = changed["CG02"][a][b]
        for name in key_path[:-1]:
            node = node[name]
        check(node[key_path[-1]] != value, f"{label}: no manipulation applied")
        node[key_path[-1]] = value
        try:
            verify(changed,expected)
        except ValueError:
            rejected.append(label)
        else:
            raise ValueError(f"Validator accepted the altered result: {label}")
    return rejected

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stories",type=Path)
    parser.add_argument("wide_csv",type=Path)
    parser.add_argument("cds_checkout",type=Path)
    parser.add_argument("--scorecard",type=Path,help="Default: Decision_Group_Scorecard.csv beside the cell JSON")
    parser.add_argument("--output",required=True,type=Path)
    args=parser.parse_args()
    scorecard=args.scorecard or args.stories.with_name("Decision_Group_Scorecard.csv")
    target=args.output.resolve()
    check(target not in (args.stories.resolve(),args.wide_csv.resolve(),scorecard.resolve(),Path(__file__).resolve()) and not target.is_relative_to(args.cds_checkout.resolve()), "Output overlaps an input")
    stories=json.loads(args.stories.read_bytes())
    expected=build_expected(args.wide_csv,args.cds_checkout)
    findings=verify(stories,expected)
    findings["flat_scorecard_rows_checked"]=verify_sheet(scorecard,stories)
    findings["invalid_result_fixtures_rejected"]=negative_controls(stories,expected)
    target.write_text(json.dumps(findings,indent=2)+"\n",encoding="utf-8")
    print(f'Checked {findings["matrix_cells_checked"]} cells and {findings["field_counts_checked"]} field totals.')

if __name__=="__main__":
    main()
