"""Reconcile original application measurements and recorded counteroffer referrals to CDS policy.

python reproduction/audit/build_policy_mechanisms.py PATH_TO_PINNED_CDS --kit .
"""
import argparse
import csv
import gzip
import io
import json
from collections import Counter
from decimal import Decimal
from pathlib import Path

import sizing_attribution as attribution
from verify_sizing import MANIFEST_SHA, PARAM_SHA, TESTED_ROUTES, checked, explanations, recalculate

SQL_SHA = "5620d2e6b309c06000364b95a8c20cb2b141853b9cfc61faf29c9d741a83cf07"
ORDER = ("APPROVE", "COUNTEROFFER", "MANUAL_REVIEW", "DECLINE")
# Section 6 compares approval maxima with > and decline minima with >=.
# Each threshold is an individual test. The final decision follows ordered rules.
FIELDS = [
    ("pd", "approve_max_estimated_pd_proxy", "modeled default risk", "approval ceiling", "pct"),
    ("pd", "counteroffer_max_estimated_pd_proxy", "modeled default risk", "counteroffer ceiling", "pct"),
    ("pd", "decline_min_estimated_pd_proxy", "modeled default risk", "decline threshold", "pct"),
    ("dti", "approve_max_dti", "debt-to-income ratio", "approval ceiling", "pct"),
    ("dti", "decline_min_dti", "debt-to-income ratio", "decline threshold", "pct"),
    ("pti", "product_approve_max_pti", "requested payment as a share of income", "product approval ceiling", "pct"),
    ("pti", "product_decline_min_pti", "requested payment as a share of income", "product decline threshold", "pct"),
    ("requestEL", "product_approve_max_requested_el", "modeled loss on the requested amount", "product approval ceiling", "usd"),
    ("requestEL", "product_decline_min_requested_el", "modeled loss on the requested amount", "product decline threshold", "usd"),
    ("request", "product_max_approved_amount", "requested amount", "product amount ceiling", "usd"),
]
SIDE_FIELDS = {"failed_counteroffer_resolution", "counteroffer_target_pti", "product_approved_el_cap",
               "product_min_counteroffer_pct", "product_max_exposure_reduction_pct", "product_min_approved_amount",
               "approved_amount_rounding_increment", "counteroffer_allowed_flag", "aggressive_counteroffer_expansion_enabled"}
FAMILY = {
    "risk": ("Which applicants crossed a stricter default-risk threshold?", "The challenger tightened the modeled default-risk limits."),
    "growth": ("Which requests qualified when the growth strategy relaxed its limits?", "The growth strategy raised default-risk and debt limits and allowed more exposure on several products."),
    "affordability": ("Which payments or debt burdens crossed the tighter limits?", "The challenger lowered debt and payment limits and reduced the payment target used to size a smaller offer."),
    "selective": ("Which smaller offers still fit when the minimum viable offer rose?", "The selective strategy changed product limits, payment targets and how much of a request an offer had to cover."),
    "guardrails": ("Where did product limits change the amount the bank could offer?", "The challenger changed the product amount and modeled-loss limits used to evaluate the same requests."),
    "route": ("Where did an unsuccessful offer test change the final decision?", "Failed counteroffer tests went to manual review under baseline and to decline under the challenger."),
    "expansion": ("Who received a smaller offer under the expanded counteroffer rules?", "The challenger opened additional routes to a counteroffer test and allowed smaller offers on affected products."),
}
FAMILY_BY_ID = ("risk growth affordability selective guardrails route affordability affordability growth risk selective "
                "risk guardrails guardrails selective guardrails guardrails expansion expansion expansion").split()
SCOPE = ("Threshold counts compare the same observed measurements with each strategy's settings. They may overlap. "
         "Offer-size checks independently apply both product rules when a test is recorded. The archive identifies which "
         "applications entered that test. Several upstream rules can act on the same request.")
PATTERNS = {
    "failed_route": "failed the size test both times. Changing the destination for a failed test sent these applications from review to decline",
    "new_pass_old_floor": "failed the baseline size test and passed under the challenger at a size below the old minimum",
    "new_fail_floor": "passed the baseline size test but fell below the minimum viable amount in the challenger test",
    "new_pass": "failed the baseline size test and passed the challenger test",
    "new_fail": "passed the baseline size test and failed the challenger test",
    "smaller": "passed both size tests and received a smaller offer under the challenger",
    "larger": "passed both size tests and received a larger offer under the challenger",
    "same_size": "passed both size tests at the same approved amount",
    "both_fail": "failed both size tests",
    "only_after": "entered the recorded counteroffer test only under the challenger",
    "only_before": "entered the recorded counteroffer test only under baseline",
    "above_risk_both": "met the modeled default-risk decline threshold in both policies",
    "within_risk_both": "had modeled default risk within both approval ceilings",
    "between_risk_both": "had modeled default risk above both approval ceilings but below both decline thresholds",
}
def dump(data, path):
    path.write_text(json.dumps(data, indent=1, ensure_ascii=False, default=str) + "\n", encoding="utf-8")

def product_label(name):
    return name.lower().replace("_", " ")

def fmt(value, unit):
    if unit == "pct":
        return format(value*100, ".4f").rstrip("0").rstrip(".") + "%"
    return "$" + f"{value:,.2f}".removesuffix(".00")

def boundary_label(field, before, after):
    _, key, name, label, unit = FIELDS[field]
    if "decline_min" in key:
        change = "no longer met" if after > before else "newly met"
    else:
        change = "came within" if after > before else "exceeded"
    return f"{change} the {label} for {name} when it moved from {fmt(before,unit)} to {fmt(after,unit)}"

def bucket():
    return {"n":0, "observations":Counter(), "examples":{}, "tested":[0,0], "first":None,"attribution":attribution.new_counts()}

def param_table(cds):
    source = next(cds.glob("Module_2*/v1.0/outputs/*_OUTPUT_strategy_run_parameter_snapshot.csv"))
    table = {}
    for row in csv.DictReader(io.StringIO(checked(source, PARAM_SHA, text=True).decode("utf-8-sig"))):
        globals_ = json.loads(row["strategy_params_jsonb"], parse_float=Decimal)
        products = json.loads(row["product_policy_params_jsonb"], parse_float=Decimal)
        table[row["module2_run_id"]] = ({k:v for k,v in globals_.items() if k in SIDE_FIELDS or k in {s[1] for s in FIELDS}},
                {p["product_type"]:{k:v for k,v in p.items() if k in SIDE_FIELDS or k in {s[1] for s in FIELDS}} for p in products})
    return table

def features(positions, old, new):
    crossings = []
    for idx,(metric, key,*_) in enumerate(FIELDS):
        lo, hi = old[key],new[key]
        if lo != hi:
            crossings.append((positions[metric], "decline_min" in key, lo, hi, ("limit",idx,lo,hi)))
    return crossings

CAPS = (("product or request","product_cap_amount","product amount cap"),
        ("payment burden","payment_cap_amount","payment-based cap"),
        ("modeled expected loss","loss_cap_amount","modeled-loss cap"))

def evidence_text(key):
    if isinstance(key,str):
        return PATTERNS[key]
    if key[0]=="size_cap":
        _,direction,side,label = key
        severity = "lower" if direction=="smaller" else "higher"
        return (f"received a {direction} offer. The {label} was {severity} under the challenger "
                f"and set the maximum before rounding under {side}")
    return boundary_label(key[1],key[2],key[3])

def summarize(stats, family, context):
    result=describe(stats,family,context)
    attr=attribution.summary(stats["attribution"])
    result["sizing_attribution"]=attr
    if attr.get("explanation") and attr["changed"]>=max(1,result["n"]*0.015):
        result["detail"]=attr["explanation"]+" "+context
        if result["headline"].startswith(f"{attr['changed']:,} of") or result["headline"].find("both size tests")>=0:
            result["example"]=attr["patterns"][0]["example"]
    return result

def describe(stats, family, context):
    n = stats["n"]
    if not n:
        return {"headline":"No matched applications took this path.", "detail":"This pair has no applications to explain.",
                "example":None, "n":0, "tested": [0,0], "measurements":[]}
    cnt = stats["observations"]
    direct = [k for k in ("failed_route","new_pass_old_floor","new_fail_floor","new_pass","new_fail","smaller","larger") if cnt[k]]
    crossings = [k for k in cnt if isinstance(k,tuple) and k[0]=="limit"]
    sizing_causes=[k for k in cnt if isinstance(k,tuple) and k[0]=="size_cap"]
    sizing_causes.sort(key=lambda k:(-cnt[k],k))
    other = [k for k in ("only_after","only_before","same_size","both_fail","above_risk_both","within_risk_both","between_risk_both") if cnt[k]]
    rank = lambda k: (-cnt[k], str(k))
    direct.sort(key=rank); crossings.sort(key=rank); other.sort(key=rank)
    # Prefer a measured policy change. One illustrative subset may not represent the whole cell.
    picks = sorted(direct+crossings,key=lambda k:(-cnt[k],0 if k in direct else 1))
    if cnt["failed_route"]:
        picks = ["failed_route"] + [k for k in picks if k != "failed_route"]
    if not picks:
        picks=other
    if not picks:
        return {"headline":f"{n:,} matched applications followed this path.", "detail":context,
                "example":stats["first"],"n":n, "tested":stats["tested"],"measurements":[]}
    lead = picks[0]
    second = next((k for k in (crossings if lead in direct else direct) if k!=lead), None)
    if lead in ("smaller","larger") and sizing_causes:
        second=next((k for k in sizing_causes if k[1]==lead),second)
    if second is None:
        second = next((k for k in (crossings+other) if k!=lead and cnt[k]>=max(1,n//10)), None)
    def line(k):
        if isinstance(k,tuple) and k[0]=="size_cap":
            return f"Within the {cnt[k[1]]:,} {k[1]} offers, {cnt[k]:,} {evidence_text(k)}."
        return f"{cnt[k]:,} of {n:,} {evidence_text(k)}."
    measurements=[{"test":list(k) if isinstance(k,tuple) else k,"count":v, "example":stats["examples"][k]} for k,v in sorted(cnt.items(),key=lambda i:(-i[1],str(i[0])))]
    return {"headline":line(lead), "detail":(line(second)+" " if second else "")+context,
            "example":stats["examples"][lead], "n":n,"tested":stats["tested"],"measurements":measurements}

def analyze(cds,kit):
    root = cds/"site/data/full"
    manifest=json.loads(checked(root/"manifest.json",MANIFEST_SHA))
    checked(next(cds.glob("Module_2*/v1.0/src/*.sql")),SQL_SHA,text=True)
    campaign=json.loads((kit/"campaign.json").read_text())
    param=param_table(cds)
    sidx={k:i for i,k in enumerate(manifest["sourceFields"])}
    oidx={k:i for i,k in enumerate(manifest["outcomeFields"])}
    scenarios={}
    for original in campaign["groups"]:
        gid=original["id"]
        pair=manifest["groups"][gid]
        source=manifest["runSource"][pair[0]]
        if source!=manifest["runSource"][pair[1]]:
            raise ValueError(f"{gid} joins different source populations")
        params=[param[manifest["runs"][i]] for i in pair]
        settings={}
        for product in params[0][1]:
            old,new=[dict(glob,**ps[product]) for glob,ps in params]
            settings[product]=(old,new,features(sidx,old,new),attribution.active(old,new))
        scenarios[gid] = (pair,source,params,settings,bucket(),{(a,b):bucket() for a in ORDER for b in ORDER},original)
    verified = [0,0]
    for spec in manifest["shards"]:
        sh=json.loads(gzip.decompress(checked(root/spec["file"],spec["sha256"])),parse_float=Decimal)
        words=sh["words"]
        for offset,(profiles,psel,os,dsel) in enumerate(sh["rows"]):
            app=f"APP-{sh['first']+offset:08}"
            cache={}
            for gid,(pair,src,params,settings,port,cells,original) in scenarios.items():
                profile=profiles[psel[src]]
                product=words[profile[sidx["product"]]]
                old,new,crossings,varying=settings[product]
                sides=[os[dsel[i]] for i in pair]
                outcomes=tuple(words[r[oidx["outcome"]]] for r in sides)
                cell=cells[outcomes]
                seen=[token for pos,minimum,lo,hi,token in crossings if
                      ((profile[pos] >= lo) != (profile[pos] >= hi) if minimum else
                       (profile[pos] > lo) != (profile[pos] > hi))]
                risk=profile[sidx["pd"]]
                if risk>=max(old["decline_min_estimated_pd_proxy"],new["decline_min_estimated_pd_proxy"]):
                    seen.append("above_risk_both")
                elif risk<=min(old["approve_max_estimated_pd_proxy"],new["approve_max_estimated_pd_proxy"]):
                    seen.append("within_risk_both")
                elif (risk>max(old["approve_max_estimated_pd_proxy"],new["approve_max_estimated_pd_proxy"]) and
                      risk<min(old["decline_min_estimated_pd_proxy"],new["decline_min_estimated_pd_proxy"])):
                    seen.append("between_risk_both")
                candidate=[]
                for side,(run,raw,setting) in enumerate(zip(pair,sides,(old,new))):
                    resolution=words[raw[oidx["resolution"]]]
                    if resolution not in TESTED_ROUTES:
                        if outcomes[side]=="COUNTEROFFER": raise ValueError(f"Unrecognized test route {gid}/{app}")
                        candidate.append(None);continue
                    if run not in cache:
                        source_profile={k:profile[sidx[k]] for k in ("request","pti","pd","lgd")}
                        calc=recalculate(source_profile,setting)
                        observed={"outcome":outcomes[side],"approved":raw[oidx["approved"]]}
                        if any(explanations(calc,observed,setting["failed_counteroffer_resolution"])):
                            raise ValueError(f"Conditional size / decision mismatch {gid} {app} {run}")
                        cache[run]=calc
                    candidate.append(cache[run]);verified[side]+=1
                a,b=candidate
                if a and b:
                    if a["feasible"] and b["feasible"]:
                        direction="smaller" if b["rounded"]<a["rounded"] else "larger" if b["rounded"]>a["rounded"] else "same_size"
                        seen.append(direction)
                        for binding,key,label in CAPS:
                            if direction=="smaller" and binding in b["binding"] and b[key]<a[key]:
                                seen.append(("size_cap",direction,"the challenger",label))
                            elif direction=="larger" and binding in a["binding"] and b[key]>a[key]:
                                seen.append(("size_cap",direction,"baseline",label))
                    elif not a["feasible"] and b["feasible"]:
                        seen.append("new_pass")
                        if a["rounded"]<a["floor"] and b["rounded"]<a["floor"]:seen.append("new_pass_old_floor")
                    elif a["feasible"] and not b["feasible"]:
                        seen.append("new_fail")
                        if b["rounded"]<b["floor"]:seen.append("new_fail_floor")
                    else:
                        seen.append("both_fail")
                        if outcomes==("MANUAL_REVIEW","DECLINE") and old["failed_counteroffer_resolution"]!=new["failed_counteroffer_resolution"]:
                            seen.append("failed_route")
                elif a:seen.append("only_before")
                elif b:seen.append("only_after")
                combos=()
                if a and b and (outcomes[0]!=outcomes[1] or sides[0][oidx["approved"]]!=sides[1][oidx["approved"]]):
                    inputs={k:profile[sidx[k]] for k in ("request","pd","lgd")}
                    combos=attribution.minimal(inputs,a,b,old,new,varying)
                    if not combos:raise ValueError(f"Changed source result has no changed sizing result {gid} {app}")
                for agg in (port,cell):
                    attribution.record(agg["attribution"],a,b,combos,app)
                    agg["n"]+=1
                    if not agg["first"]:agg["first"]=app
                    agg["tested"][0]+=int(bool(a));agg["tested"][1]+=int(bool(b))
                    agg["observations"].update(seen)
                    for key in seen:
                        if key not in agg["examples"]:agg["examples"][key]=app
    data={"schema":1,"checked_fields":[dict(zip(("source","parameter","label","limit","unit"),field)) for field in FIELDS],"groups":{}}
    totals=nonempty=0
    for gid,(pair,src,params,settings,port,cells,original) in scenarios.items():
        family=FAMILY_BY_ID[int(gid[2:])-1]
        question,context=FAMILY[family]
        if port["n"]!=original["matched"]:raise ValueError(f"{gid} match count")
        parameters={side:{"global":p[0],"products":p[1]} for side,p in zip(("baseline","challenger"),params)}
        item={"question":question,"policy_context":context,"scope":SCOPE, "parameters":parameters,
              "portfolio":summarize(port,family,context),"cells":{a:{} for a in ORDER}}
        for (a,b),s in cells.items():
            if s["n"]!=original["transitions"][a][b]:raise ValueError(f"{gid}/{a}/{b} membership")
            nonempty+=int(bool(s["n"]));item["cells"][a][b]=summarize(s,family,context)
        totals+=port["n"];data["groups"][gid]=item
    receipt={"schema":1,"source_commit":campaign["pinned_cds"],"manifest_sha256":MANIFEST_SHA,"parameter_snapshot_sha256":PARAM_SHA,"sql_sha256":SQL_SHA,
             "shards_hash_checked":len(manifest["shards"]),"registered_pairs":len(scenarios),"paired_application_comparisons":totals,
             "decision_cells_reconciled":len(scenarios)*16,"populated_cells":nonempty,
             "conditional_counteroffer_tests_rebuilt":{"baseline_side_occurrences":verified[0],"challenger_side_occurrences":verified[1]},
             "both_sides_recorded_size_test": sum(g["portfolio"]["sizing_attribution"]["both_tested"] for g in data["groups"].values()),
             "size_or_decision_changed_both_tested": sum(g["portfolio"]["sizing_attribution"]["changed"] for g in data["groups"].values()),
             "minimal_bundle_definition":"Hold the applicant and referral fixed. Apply subsets of changed sizing settings to baseline and require the challenger final decision and approved amount. Return all inclusion-minimal sufficient bundles, including alternatives.",
             "conditional_decision_and_amount_mismatches":0,"scope":SCOPE}
    data["sources"]=receipt
    return data,receipt

if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument("cds",type=Path);parser.add_argument("--kit",type=Path,default=Path("."))
    args=parser.parse_args();data,receipt=analyze(args.cds,args.kit)
    dump(data,args.kit/"policy_mechanisms.json");dump(receipt,args.kit/"reproduction/audit/policy_mechanisms_validation.json")
    print(json.dumps(receipt,indent=2))
