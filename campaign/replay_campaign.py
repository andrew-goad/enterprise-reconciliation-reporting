"""Reconcile all 20 published CDS strategy pairs. Python 3.10+; standard library only.

python replay_campaign.py path/to/credit_decisioning_strategy --output campaign.json

Input files are pinned to the named public edition. Select one archived execution
per run. Use registry and historical QA to establish comparable source populations,
then compare ten recorded outputs on every application in every registered pair.
"""
import argparse
import csv
import gzip
import hashlib
import io
import json
import os
import tempfile
from collections import Counter
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path

PIN = "ebd2b8e57f26d5ecc879690c1f513e347ce013dc"
DIGESTS = {
    "manifest": "f75d8c848d1a285844d796d293eb7ae3b44bcbd8442d0d3282329332d07dc934",
    "run_registry": "50da5c6c50764f0e18c5524e04d718cb511d57c2da303b0b57cb438f013bfb04",
    "pair_registry": "db3255d4bc718e6e73c299b5153654b0ff18d522dcac9799ace4b140922ce8dc",
    "17.12": "825f822929d81df9d03db2a03f204f144e2c93a3fa30c4f8006923bd6bfa61cd",
    "17.13": "fb6b0eb33f2ef528878e8474d9f806653d0ca547a641c418bc34660629b5392d",
    "17.14": "d448f451b0aa1e68e0f4bf1a204bae7ebb786b2576176c9213c511a7a9ce37df",
    "17.15": "3de251ee5378d6e6739e9bc2d6293b2f2975350284b3165040fc36589dd3b116",
}
FIELDS = {
    "outcome": "decision_outcome", "approved": "approved_amount",
    "approvedEL": "approved_expected_loss_amount", "payment": "approved_monthly_payment_proxy",
    "pti": "approved_payment_to_income_ratio", "primary": "primary_reason_code",
    "secondary": "secondary_reason_code", "tertiary": "tertiary_reason_code",
    "path": "decision_path", "resolution": "decision_resolution_source",
}
SOURCE_FIELDS = ["product", "band", "score", "income", "dti", "request", "payment", "pti", "pd", "lgd", "requestEL"]
CATEGORIES = ["APPROVE", "COUNTEROFFER", "MANUAL_REVIEW", "DECLINE"]
OFFER = {"APPROVE", "COUNTEROFFER"}
RATE_FIELDS = dict(zip(CATEGORIES, ("approval_rate","counteroffer_rate","manual_review_rate","decline_rate")))
LINEAGE = ["module1_scenario_set_name", "module1_scenario_name", "population_id"]
METADATA = ["module2_run_id", "strategy_run_id", "strategy_run_ts", "strategy_set_name", "strategy_name"]
SUM_FIELDS = ["matched", "decision_changed", "any_output_changed", "offer_changed", "gained", "lost", "net"]


def require(condition, message):
    if not condition:
        raise ValueError(message)


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def canonical_text(path, expected):
    raw = path.read_bytes()
    if digest(raw) != expected:
        # Attribute only byte differences caused by Git checkout line endings.
        lf = raw.replace(b"\r\n", b"\n")
        for candidate in (lf, lf.replace(b"\n", b"\r\n")):
            if digest(candidate) == expected:
                raw = candidate
                break
        else:
            raise ValueError(f"Input does not match the public revision: {path.name}")
    return raw.decode("utf-8-sig")


def indexed(text, key, label):
    result = {}
    for row in csv.DictReader(io.StringIO(text)):
        ident = row[key]
        require(ident and ident not in result, f"Missing or duplicate {key} in {label}")
        result[ident] = row
    return result


def one_file(folder, glob):
    paths = list(folder.glob(glob))
    require(len(paths) == 1, f"Expected one {glob} in {folder}")
    return paths[0]


def read_inputs(repo):
    base = one_file(repo, "Module_2_Credit_Policy_Strategy*") / "v1.0"
    archive = repo / "site/data/full"
    paths = {"manifest": archive / "manifest.json"}
    for key, raw in [("run_registry","run"), ("pair_registry","comparison")]:
        paths[key] = one_file(base/"outputs", f"*_OUTPUT_strategy_{raw}_campaign_registry.csv")
    for key in ["17.12", "17.13", "17.14", "17.15"]:
        paths[key] = one_file(base/"tests/review_queries/campaign", f"*_{key}_QA_*_campaign.csv")
    checks = {key: {"path": path.relative_to(repo).as_posix(), "sha256": DIGESTS[key]} for key,path in paths.items()}
    manifest = json.loads(canonical_text(paths.pop("manifest"), DIGESTS["manifest"]))
    tables = {}
    for key,path in paths.items():
        grain = "module2_run_id" if key in ("run_registry", "17.14") else "comparison_group_id"
        tables[key] = indexed(canonical_text(path,DIGESTS[key]), grain, key)
    require(manifest["kind"] == "original-full-dbeaver", "Wrong archive kind")
    require(manifest["outcomeFields"] == list(FIELDS) and manifest["sourceFields"] == SOURCE_FIELDS, "Archive field contract drift")
    require(manifest["applications"] == 50000 and len(manifest["shards"]) == 500, "Incomplete public archive")
    runs = manifest["runs"]
    groups = set(manifest["groups"])
    require(len(runs) == len(set(runs)) == 39, "Expected 39 distinct executions")
    require(groups == {f"CG{i:02}" for i in range(1, 21)}, "Incomplete pair registry")
    require(len(manifest["runSource"]) == len(runs) and set(manifest["executionProvenance"]) == set(runs), "Incomplete execution lineage")
    for key,rows in tables.items():
        expected = set(runs) if key in ("run_registry", "17.14") else groups
        require(set(rows) == expected, f"Registry mismatch in {key}")
    for i,run in enumerate(runs):
        row, native = tables["run_registry"][run], tables["17.14"][run]
        src = manifest["sources"][manifest["runSource"][i]]
        require(row["module1_run_id"] == native["module1_run_id"] == src, f"{run}: source identity")
        require(all(row[k] == native[k] for k in [*LINEAGE,"strategy_name","strategy_version"]), f"{run}: snapshot context mismatch")
    return archive,manifest,tables,checks


def matrices(value):
    return {a:{b:value for b in CATEGORIES} for a in CATEGORIES}


def setup_group(group_id, manifest, tables):
    a,b = manifest["groups"][group_id]
    runs = manifest["runs"]
    ids = [runs[a], runs[b]]
    records = [tables[k][group_id] for k in ("pair_registry","17.12","17.13","17.15")]
    reg,ready,cons,delta = records
    for row in records:
        require([row["baseline_module2_run_id"],row["challenger_module2_run_id"]] == ids, f"{group_id}: paired executions disagree")
        require(all(row[k] == reg[k] and row[k] for k in LINEAGE), f"{group_id}: no common lineage")
    for j,(run,side) in enumerate(zip(ids,("baseline","challenger"))):
        row = tables["run_registry"][run]
        require(all(row[k] == reg[k] for k in LINEAGE), f"{group_id}: run {run} has a different source slice")
        require(row["strategy_name"] == reg[side+"_strategy_name"] == delta[side+"_strategy_name"], f"{group_id}: wrong policy in {side}")
        require(reg[side+"_strategy_version"] == row["strategy_version"], f"{group_id}: strategy version differs")
    require(ids[0] != ids[1] and manifest["runSource"][a] == manifest["runSource"][b], f"{group_id}: incompatible treatments or sources")
    require(ready["readiness_status"] == delta["comparison_readiness_status"] == "READY_FOR_MATCHED_COMPARISON", f"{group_id}: identity QA did not pass")
    for k in ("expected_module1_source_rows","expected_module1_distinct_application_id_count","baseline_archived_rows","challenger_archived_rows","baseline_distinct_application_id_count","challenger_distinct_application_id_count","matched_application_id_count"):
        require(int(ready[k]) == manifest["applications"], f"{group_id}: unexpected {k} in 17.12")
    for k in ("baseline_only_application_id_count", "challenger_only_application_id_count"):
        require(int(ready[k]) == int(delta[k]) == 0, f"{group_id}: one-sided application")
    require(int(cons["matched_application_count"]) == int(delta["matched_application_id_count"]) == manifest["applications"], f"{group_id}: wrong matched count")
    mismatch = {k:int(v) for k,v in cons.items() if k.endswith("_mismatch_count")}
    require(len(mismatch) == 13 and not any(mismatch.values()), f"{group_id}: mismatched original source fields or lineage")
    require(cons["source_consistency_status"] == delta["source_consistency_status"] == "SOURCE_FIELDS_MATCH", f"{group_id}: original sources disagree")
    return {
        "id":group_id, "name":reg["comparison_set_name"], "baseline_run":ids[0], "challenger_run":ids[1],
        "baseline_strategy":reg["baseline_strategy_name"], "challenger_strategy":reg["challenger_strategy_name"],
        "source_run":manifest["sources"][manifest["runSource"][a]], "scenario_set":reg[LINEAGE[0]],
        "scenario":reg[LINEAGE[1]], "population_id":reg[LINEAGE[2]], "showcase":reg["showcase_name"],
        "focus":reg["primary_metric_focus"], "matched":0, "any_output_changed":0,
        "field_counts":dict.fromkeys(FIELDS.values(),0), "transitions":matrices(0), "examples":matrices(None),
        "baseline_only":0, "challenger_only":0, "original_source_mismatch_counts":mismatch,
    }


def checked_shard(folder,spec):
    raw = (folder/spec["file"]).read_bytes()
    require(len(raw) == spec["bytes"] and digest(raw) == spec["sha256"], f"Invalid packed shard {spec['file']}")
    payload = gzip.decompress(raw)
    require(len(payload) == spec["uncompressedBytes"] and digest(payload) == spec["uncompressedSha256"], f"Invalid expanded shard {spec['file']}")
    shard = json.loads(payload,parse_float=Decimal)
    require(shard["first"] == spec["first"] and len(shard["rows"]) == spec["last"]-spec["first"]+1, "Incomplete application span")
    return shard


def observe_group(group,left,right,app):
    before,after = left[0],right[0]
    group["matched"] += 1
    group["transitions"][before][after] += 1
    if group["examples"][before][after] is None:
        group["examples"][before][after] = app
    if left != right:
        group["any_output_changed"] += 1
        for key,lval,rval in zip(FIELDS.values(),left,right):
            if lval != rval:
                group["field_counts"][key] += 1


def fmt_money(value):
    return format(Decimal(value).quantize(Decimal(".01"),rounding=ROUND_HALF_UP), "f")


def near_cash(expected, reconstructed, label):
    # Stored JSON decimals can represent a binary double. Compare the total,
    # before rounding to the dollar-and-cent display, against native QA.
    require(abs(Decimal(expected)-reconstructed) < Decimal("0.005"), f"{label}: {expected} vs {reconstructed}")


def finish_run(run, counts, totals, native, manifest):
    n = sum(counts.values())
    require(n == manifest["applications"] == int(native["applications"]), f"{run}: #applications")
    for c,field in RATE_FIELDS.items():
        require(Decimal(native[field])*n == counts[c], f"{run}: {field}")
    offers = sum(counts[c] for c in OFFER)
    require(Decimal(native["simulated_offer_exposure_rate"])*n == offers, f"{run}: offer rate")
    for expected,value in zip(("total_approved_amount","total_approved_expected_loss_amount"),totals):
        near_cash(native[expected],value,f"{run}: {expected}")
    return {"id":run, "applications":n, "offers":offers,"category_counts":dict(counts),
            "approved_amount":fmt_money(totals[0]),"approved_expected_loss":fmt_money(totals[1]),
            "source_run":native["module1_run_id"], "scenario":native["module1_scenario_name"], "strategy":native["strategy_name"],
            "execution":manifest["executionProvenance"][run]}


def finish_group(g,native,run_summary,raw_totals):
    left,right=[run_summary[g[key]] for key in ("baseline_run","challenger_run")]
    matrix=g["transitions"]
    n=g["matched"]
    require(n == left["applications"] == right["applications"], f"{g['id']}: incomplete group")
    for c,rate in RATE_FIELDS.items():
        row=sum(matrix[c].values())
        column=sum(matrix[x][c] for x in CATEGORIES)
        require(row == left["category_counts"][c] and column == right["category_counts"][c], f"{g['id']}: invalid matrix margin {c}")
        require(Decimal(native["baseline_"+rate])*n == row and Decimal(native["challenger_"+rate])*n == column and Decimal(native["delta_"+rate])*n == column-row,f"{g['id']}: 17.15 {rate}")
    g["decision_changed"]=n-sum(matrix[c][c] for c in CATEGORIES)
    require(g["decision_changed"] == g["field_counts"]["decision_outcome"],"Decision-field count disagrees with matrix")
    g["gained"]=sum(matrix[a][b] for a in CATEGORIES if a not in OFFER for b in OFFER)
    g["lost"]=sum(matrix[a][b] for a in OFFER for b in CATEGORIES if b not in OFFER)
    g["offer_changed"]=g["gained"]+g["lost"]
    g["net"]=g["gained"]-g["lost"]
    g["baseline_offers"],g["challenger_offers"]=left["offers"],right["offers"]
    require(g["net"] == right["offers"]-left["offers"] == Decimal(native["delta_simulated_offer_exposure_rate"])*n, f"{g['id']}: net offers")
    require(g["offer_changed"] <= g["decision_changed"] <= g["any_output_changed"] <= n, "Invalid inclusion ordering")
    for j,(name,source) in enumerate([("amount","total_approved_amount"), ("expected_loss","total_approved_expected_loss_amount")]):
        lo,hi=[raw_totals[run["id"]][j] for run in (left,right)]
        for prefix,raw in [("baseline",lo),("challenger",hi),("delta",hi-lo)]:
            ref=native[f"{prefix}_{source}"]
            near_cash(ref,raw,f"{g['id']}: {prefix}_{name}")
            g[f"{prefix}_{name}"]=fmt_money(ref)


def observations(archive,m,selected_id=None, *, include_source=False):
    """Yield checked, joined archive rows. A single ID requires just its addressed shard."""
    runs=m["runs"]
    next_id=1
    symbol_positions=[i for i,field in enumerate(FIELDS) if field in m["symbolFields"]]
    for part in m["shards"]:
        require(part["first"]==next_id,"Gap, duplicate or unsorted archive application ID")
        if selected_id is not None and not part["first"] <= selected_id <= part["last"]:
            next_id=part["last"]+1
            continue
        shard=checked_shard(archive,part)
        words=shard["words"]
        for sources,srefs,decisions,drefs in shard["rows"]:
            app=f"APP-{next_id:08d}"
            next_id+=1
            if selected_id is not None and next_id-1 != selected_id:
                continue
            require(len(drefs)==len(runs) and len(srefs)==len(m["sources"]), f"Missing run or source row at {app}")
            require(all(isinstance(i,int) and 0<=i<len(sources) for i in srefs),f"Source lookup out of range at {app}")
            require(all(len(s)==len(m["sourceFields"]) for s in sources),f"Invalid source width at {app}")
            expanded=[]
            for raw in decisions:
                require(len(raw)==len(FIELDS), f"Invalid outcome width at {app}")
                vals=list(raw)
                for i in symbol_positions:
                    k=vals[i]
                    if k is not None:
                        require(isinstance(k,int) and 0<=k<len(words),f"Invalid symbol at {app}")
                        vals[i]=words[k]
                outcome=vals[0]
                require(outcome in CATEGORIES,f"Unsupported decision at {app}")
                if outcome in OFFER:
                    require(all(v is not None and v >= 0 for v in vals[1:5]), f"Incomplete offer terms at {app}")
                elif outcome=="MANUAL_REVIEW":
                    require(all(v is None for v in vals[1:5]), f"Manual review with non-null terms at {app}")
                else:
                    require(all(v==0 for v in vals[1:5]), f"Decline with non-zero terms at {app}")
                expanded.append(vals)
            require(all(isinstance(i,int) and 0<=i<len(expanded) for i in drefs), f"Missing decision at {app}")
            by_run=[expanded[i] for i in drefs]
            if include_source:
                decoded = []
                for row in sources:
                    result = []
                    for name, value in zip(m['sourceFields'],row,strict=True):
                        if value is not None and name in m['symbolFields']:
                            require(isinstance(value,int) and 0 <= value < len(words),f"Invalid source symbol at {app}")
                            value = words[value]
                        result.append(value)
                    decoded.append(result)
                yield app, by_run, [decoded[idx] for idx in srefs]
            else:
                yield app, by_run
    require(next_id-1==m["applications"],"Missing tail of application archive")


def compute(repo):
    archive,m,tables,checks=read_inputs(repo)
    groups=[setup_group(g,m,tables) for g in sorted(m["groups"])]
    pairs=[m["groups"][g["id"]] for g in groups]
    runs=m["runs"]
    counts=[dict.fromkeys(CATEGORIES,0) for _ in runs]
    money=[[Decimal(0),Decimal(0)] for _ in runs]
    for app,by_run in observations(archive,m):
        for i,values in enumerate(by_run):
            cat=values[0]
            counts[i][cat]+=1
            if cat in OFFER:
                money[i][0]+=values[1]
                money[i][1]+=values[2]
        for g,(a,b) in zip(groups,pairs):
            observe_group(g,by_run[a],by_run[b],app)
    per_run={run:finish_run(run,counts[i],money[i],tables["17.14"][run],m) for i,run in enumerate(runs)}
    raw_totals=dict(zip(runs,money))
    for g in groups:
        finish_group(g,tables["17.15"][g["id"]],per_run,raw_totals)
    totals={k:sum(g[k] for g in groups) for k in SUM_FIELDS}
    used_runs={run for g in groups for run in (g["baseline_run"],g["challenger_run"])}
    return {"schema":1, "pinned_cds":PIN, "historical_authority":m["authorityCommit"], "inputs":checks,
        "source_archive_sha256":m["inputFiles"][0]["sha256"], "applications":m["applications"],
        "shards_verified":len(m["shards"]), "registered_pairs":len(groups), "archived_runs":len(runs),
        "paired_runs":sorted(used_runs),"unpaired_runs":sorted(set(runs)-used_runs),
        "archived_application_run_observations":len(runs)*m["applications"],
        "distinct_module1_source_runs":len(m["sources"]), "paired_source_runs":sorted({g["source_run"] for g in groups}),
        "contract":{"pair_key":[*LINEAGE,"application_id"],"retain_separately_from_outputs":METADATA,"outcome_fields":list(FIELDS.values()),
                    "offer_outcomes":["APPROVE","COUNTEROFFER"],"categories":CATEGORIES,
                    "source_evidence":"The archive stores a shared original source profile per selected Module 1 run. Historical QA 17.12 checked keys on both sides and 17.13 compared original source fields and lineage.",
                    "denominator":"One matched application in one registered pair. Across pairs the same application IDs, source scenarios or baseline executions can recur.",
                    "money":"Offer amounts and modeled approved expected loss are summed before rounding. Reported dollar totals use the historical native decimal values, matched within half a cent. No take-up or realized loss is observed."},
        "totals":totals, "runs":list(per_run.values()), "groups":groups}


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("cds_checkout",type=Path)
    parser.add_argument("--output",type=Path,default=Path("campaign.json"))
    args=parser.parse_args()
    target=args.output.resolve()
    repo=args.cds_checkout.resolve()
    if target.is_relative_to(repo):
        parser.error("Choose an output path outside the input repository.")
    result=compute(repo)
    target.parent.mkdir(parents=True,exist_ok=True)
    with tempfile.NamedTemporaryFile("w",encoding="utf-8",dir=target.parent,delete=False) as f:
        scratch=Path(f.name)
        try:
            json.dump(result,f,indent=2,ensure_ascii=False)
            f.write("\n")
        except BaseException:
            scratch.unlink(missing_ok=True)
            raise
    try:
        os.replace(scratch,target)
    finally:
        scratch.unlink(missing_ok=True)
    print(f"Verified {result['archived_runs']} runs, {result['registered_pairs']} pairs and {result['totals']['matched']:,} paired observations. Wrote {target}.")

if __name__=="__main__":
    main()
