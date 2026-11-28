"""Rebuild BR-05 offer sizing from the original CDS inputs for CG14 and CG18.

Run: python verify_sizing.py PATH_TO_CDS --output sizing_checks.json
The sizing function uses only product parameters and the original requested position.
Recorded routing identifies the tested cohort. This check cannot establish who
should have been routed into a counteroffer test in the first place.
"""
import argparse
from collections import Counter
import csv
from decimal import Decimal, ROUND_HALF_UP
import gzip
import hashlib
import io
import json
from pathlib import Path

D = Decimal
ZERO = D(0)
ONE = D(1)
MANIFEST_SHA = "f75d8c848d1a285844d796d293eb7ae3b44bcbd8442d0d3282329332d07dc934"
PARAM_SHA = "7805e3388b5618e3e43a7225de3bdd95068574d3cab4499ec0fa16c4f645dafa"
FEATURED = {"CG14": "APP-00000001", "CG18": "APP-00040465"}
TESTED_ROUTES = {
    "COUNTEROFFER_FEASIBILITY_PASSED", "COUNTEROFFER_FEASIBILITY_FAILED_TO_REVIEW",
    "COUNTEROFFER_FEASIBILITY_FAILED_TO_DECLINE",
}


def digest(data):
    return hashlib.sha256(data).hexdigest()


def checked(path, wanted, text=False):
    data = path.read_bytes()
    if digest(data) == wanted:
        return data
    if text:
        lf = data.replace(b"\r\n", b"\n")
        for normalized in (lf, lf.replace(b"\n", b"\r\n")):
            if digest(normalized) == wanted:
                return normalized
    raise ValueError(f"Source checksum mismatch: {path.name}")


def recalculate(profile, policy):
    """Apply BR-05's three ceilings, product rounding and minimum viable amount."""
    req, pti = profile["request"], profile["pti"]
    pd_lgd = profile["pd"] * profile["lgd"]
    product_cap = min(req, policy["product_max_approved_amount"])
    pti_cap = req * policy["counteroffer_target_pti"] / pti if pti > 0 else req
    loss_cap = policy["product_approved_el_cap"] / pd_lgd if pd_lgd > 0 else product_cap
    cap = min(product_cap, pti_cap, loss_cap)
    step = policy["approved_amount_rounding_increment"]
    size = (cap // step) * step
    fraction = max(policy["product_min_counteroffer_pct"], ONE - policy["product_max_exposure_reduction_pct"])
    floor = max(policy["product_min_approved_amount"], req * fraction)
    passes = policy["counteroffer_allowed_flag"] and 0 < size < req and size >= floor
    return {
        "floor": floor, "rounded": size, "margin": size - floor, "floor_pct": fraction * 100,
        "product_cap_amount": product_cap, "payment_cap_amount": pti_cap, "loss_cap_amount": loss_cap,
        "binding": [n for n,v in (("product or request", product_cap), ("payment burden", pti_cap), ("modeled expected loss", loss_cap)) if v == cap],
        "feasible": passes, "rounding_increment": step,
    }


def explanations(candidate, actual, failed_route):
    """Compare independent sizing to the recorded disposition after referral to feasibility."""
    expected_decision = "COUNTEROFFER" if candidate["feasible"] else failed_route
    expected_exposure = candidate["rounded"] if candidate["feasible"] else (None if failed_route == "MANUAL_REVIEW" else ZERO)
    return expected_decision != actual["outcome"], expected_exposure != actual["approved"]


def details(profile, policy, actual):
    c = recalculate(profile, policy)
    return {
        **{k: str(v.quantize(D(".01"), rounding=ROUND_HALF_UP)) if isinstance(v, D) else v for k,v in c.items()},
        "observed_decision": actual["outcome"], "observed_amount": actual["approved"],
        "primary": actual["primary"], "recorded_resolution": actual["resolution"],
    }


def boundary_checks(profile, config):
    tested = []
    for requested, expected in (("47500.00", True), ("47500.01", False)):
        trial = recalculate({**profile, "request": D(requested)}, config)
        assert trial["rounded"] == 19000 and trial["feasible"] == expected
        tested.append({"request": requested, "floor_unrounded": str(trial["floor"]),
                       "rounded_candidate": str(trial["rounded"]), "feasible": expected})
    trial = recalculate(profile,config)
    assert explanations(trial, {"outcome":"COUNTEROFFER","approved":D("18500")}, "MANUAL_REVIEW") == (False, True)
    assert explanations(trial, {"outcome":"MANUAL_REVIEW","approved":None}, "MANUAL_REVIEW") == (True, True)
    return {"artificial_floor_edges": tested, "wrong_offer_amount_detected": True,
            "missing_offer_on_a_tested_case_detected": True,
            "scope": "Synthetic fixtures for an application already routed to testing."}


def run(cds):
    folder = cds / "site/data/full"
    manifest = json.loads(checked(folder/"manifest.json", MANIFEST_SHA))
    paramfile = next(cds.glob("Module_2*/v1.0/outputs/*_OUTPUT_strategy_run_parameter_snapshot.csv"))
    params = csv.DictReader(io.StringIO(checked(paramfile,PARAM_SHA,text=True).decode("utf-8-sig")))
    products, failed = {}, {}
    for r in params:
        run_id = r["module2_run_id"]
        products[run_id] = {p["product_type"]:p for p in json.loads(r["product_policy_params_jsonb"], parse_float=D)}
        failed[run_id] = json.loads(r["strategy_params_jsonb"])["failed_counteroffer_resolution"]
    source_fields, outcome_fields = manifest["sourceFields"], manifest["outcomeFields"]
    symbols = set(manifest["symbolFields"])
    results = {}
    runs, paired = {}, {}
    for key in FEATURED:
        left, right = manifest["groups"][key]
        assert manifest["runSource"][left] == manifest["runSource"][right]
        paired[key]=(left,right)
        results[key]={"source":manifest["sources"][manifest["runSource"][left]],"pair": [manifest["runs"][i] for i in (left,right)],
                      "reason_changes":Counter(),"risk_sets":{s:Counter() for s in ("baseline","challenger")}, "totals":Counter()}
        runs[key] = (manifest["runs"][left],manifest["runs"][right])
    for spec in manifest["shards"]:
        shard = json.loads(gzip.decompress(checked(folder/spec["file"],spec["sha256"])), parse_float=D)
        def decode(keys, values):
            return {k:shard["words"][v] if k in symbols and v is not None else v for k,v in zip(keys,values,strict=True)}
        for offset, (profiles, selected, outcomes, selected_out) in enumerate(shard["rows"]):
            app = f"APP-{shard['first']+offset:08}"
            for group, pair in paired.items():
                result = results[group]
                profile = decode(source_fields, profiles[selected[manifest["runSource"][pair[0]]]])
                sides = [decode(outcome_fields, outcomes[selected_out[i]]) for i in pair]
                tested = []
                assessed = []
                for tag, actual, run_id in zip(("baseline","challenger"),sides,runs[group]):
                    counts = result["risk_sets"][tag]
                    counts["all_applications"] += 1
                    in_scope = actual["resolution"] in TESTED_ROUTES
                    tested.append(in_scope)
                    if not in_scope:
                        assessed.append(None)
                        if actual["outcome"] == "COUNTEROFFER":
                            counts["counteroffer_with_unrecognized_test_route"] += 1
                        continue
                    counts["recorded_as_tested"] += 1
                    candidate = recalculate(profile, products[run_id][profile["product"]])
                    assessed.append(candidate)
                    counts["expected_pass"] += int(candidate["feasible"])
                    counts["expected_fail"] += int(not candidate["feasible"])
                    bad_decision, bad_amount = explanations(candidate,actual,failed[run_id])
                    counts["decision_disagrees"] += int(bad_decision)
                    counts["amount_disagrees"] += int(bad_amount)
                old, new = sides
                totals=result["totals"]
                totals["all_applications"]+=1
                gained = old["outcome"] in ("MANUAL_REVIEW","DECLINE") and new["outcome"] in ("APPROVE","COUNTEROFFER")
                totals["gained_offer"] += int(gained)
                if gained and all(tested):
                    before, after = assessed
                    totals["gained_offer_both_tested"] += 1
                    if (before["rounded"] < before["floor"] and after["feasible"]
                            and after["rounded"] < before["floor"]):
                        totals["gain_new_offer_below_former_floor"] += 1
                        if before["binding"] == after["binding"] == ["modeled expected loss"]:
                            totals["gain_new_offer_below_former_floor_loss_binding_both"] += 1
                totals["both_recorded_as_tested"]+=int(all(tested))
                totals["both_fields_and_routes_unchanged"]+=int(old==new)
                if old["outcome"] != new["outcome"]:
                    totals["changed_disposition"]+=1
                    result["reason_changes"][(old["primary"],new["primary"])]+=1
                if app==FEATURED[group] or ("unchanged_tested_example" not in result and old==new and all(tested)):
                    row = {"application":app,"requested":str(profile["request"]),"product":profile["product"]}
                    for tag,actual,run_id in zip(("baseline","challenger"),sides,runs[group]):
                        row[tag] = details(profile,products[run_id][profile["product"]],actual)
                    if app==FEATURED[group]:
                        result["featured"]=row
                        if group=="CG18":
                            result["negative_controls"]=boundary_checks(profile,products[runs[group][1]][profile["product"]])
                    if old==new and all(tested) and "unchanged_tested_example" not in result:
                        result["unchanged_tested_example"]=row
    for group,result in results.items():
        result["common_reason_changes"]=[{"baseline_primary":a,"challenger_primary":b,"applications":n}
                                        for (a,b),n in result.pop("reason_changes").most_common(4)]
        for counts in result["risk_sets"].values():
            if counts["all_applications"] != manifest["applications"] or counts["decision_disagrees"] or counts["amount_disagrees"] or counts["counteroffer_with_unrecognized_test_route"]:
                raise ValueError(f"{group} sizing mismatch: {dict(counts)}")
        assert result["totals"]["all_applications"] == manifest["applications"]
    return {"manifest_sha256":MANIFEST_SHA,"parameter_snapshot_sha256":PARAM_SHA,
            "scope":"BR-05 sizing on independently calculated source inputs and product settings. Recorded referral supplies cohort membership. No claim about upstream eligibility.",
            "parameter_provenance":"Historical registered snapshots for all runs. CG18's M2-01 outcome slice is the May 28 refresh checked against original settings.",
            **results}


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("cds",type=Path)
    parser.add_argument("--output",required=True,type=Path)
    args=parser.parse_args()
    verified=run(args.cds)
    args.output.write_text(json.dumps(verified,indent=2,default=str)+"\n",encoding="utf-8")
    print("Verified all four conditional sizing cohorts and issued a receipt.")
