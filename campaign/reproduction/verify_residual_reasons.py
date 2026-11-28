"""Verify three ranked reasons on every CDS policy endpoint and isolate stable-decision/amount changes.

python reproduction/verify_residual_reasons.py PATH_TO_CDS --paired-csv ../campaign-results/all-pairs.csv --output ../residual_policy.json
Requires NumPy. The paired CSV is generated with export_applications.py --all-pairs (original layout).
"""
import argparse
from collections import Counter, defaultdict
import csv
from decimal import Decimal
import gzip
import hashlib
from itertools import combinations
import json
from pathlib import Path
import numpy as np

from audit.check_cg06_rule import PIN, source_url
from audit.replay_policy_routes import (load_archive, available_settings, get_inputs, expand, compute, DECISIONS,
                                        ROUTE_DECISION, RESOLUTIONS, ROUTES, FAMILIES, same)
from audit.replay_reason_slots import CODES, INDEX, eligible

FIELDS = ("decision_outcome","approved_amount","approved_expected_loss_amount","approved_monthly_payment_proxy",
          "approved_payment_to_income_ratio","primary_reason_code","secondary_reason_code","tertiary_reason_code",
          "decision_path","decision_resolution_source")
REASON_FIELDS = FIELDS[5:8]
DETAIL_FIELDS = FIELDS[5:]
LEDGER_HASH = "21052a6deff0027672cc140a30ceb39fd3b2a22c9ac5ce45b38fca80be477f60"


def field_census(path):
    """Compare stored sides afresh, including missing versus zero and exact typed decimal equality."""
    residuals = {}
    partitions = Counter()
    raw_only = 0
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for block in iter(lambda:source.read(1024*1024), b""):
            digest.update(block)
    if digest.hexdigest()!=LEDGER_HASH:
        raise ValueError("Paired ledger differs from the archived full-export receipt")
    with path.open(encoding="utf-8-sig",newline="") as source:
        rows=csv.reader(source); header=next(rows)
        positions=[(header.index("baseline_"+col),header.index("challenger_"+col)) for col in FIELDS]
        id_index=header.index("application_id")
        for r in rows:
            group=r[0]
            row_id=int(r[id_index][4:])
            changes=[]
            for i,(left,right) in enumerate(positions):
                a,b=r[left],r[right]
                if a==b: continue
                if 1<=i<=4 and a and b and Decimal(a)==Decimal(b):
                    raw_only+=1
                    continue
                changes.append(i)
            if not changes: part="all_ten_fields_unchanged"
            elif 0 in changes: part="decision_changed"
            elif 1 in changes: part="same_decision_amount_changed"
            else:
                part="same_decision_and_amount_other_fields_changed"
                key=group,row_id
                if key in residuals: raise ValueError(f"Duplicate residual case {key}")
                residuals[key]=(r[positions[0][0]],tuple(FIELDS[i] for i in changes))
            partitions[part]+=1
    return residuals,partitions,raw_only


def observed_slots(root,m):
    slots=np.zeros((len(m["runs"]),50000,3),dtype="uint8")
    for shard in m["shards"]:
        sh=json.loads(gzip.decompress((root/"site/data/full"/shard["file"]).read_bytes()))
        for i,(_,_,all_outputs,indexes) in enumerate(sh["rows"],sh["first"]-1):
            coded=[[INDEX[None if v is None else sh["words"][v]] for v in row[5:8]] for row in all_outputs]
            slots[:,i]=np.asarray(coded,dtype="uint8")[indexes]
    return slots


def stats():
    return {"n":0,"routes_changed":0,"fields":dict.fromkeys(DETAIL_FIELDS,0),"example":None}


def record(bucket, changes, app):
    bucket["n"]+=1
    bucket["routes_changed"]+=int("decision_path" in changes)
    if bucket["example"] is None: bucket["example"]=app
    for field in changes:bucket["fields"][field]+=1


def code_list(mask):
    return [label for bit,label in enumerate(CODES[1:]) if mask & 1 << bit]


def assert_slots_match(rebuilt, archived, run):
    bad = np.flatnonzero(np.any(rebuilt != archived, axis=1))
    if len(bad):
        i = int(bad[0])
        raise ValueError(f"{run} has {len(bad)} records with a wrong reason. "
                         f"First row {i+1}: rebuilt {[CODES[x] for x in rebuilt[i]]}, "
                         f"archived {[CODES[x] for x in archived[i]]}")


def sufficient_settings(inputs, old, new, expected_route, expected_cents, expected_slots):
    """Inclusion-minimal registered family changes for exact route, amount and all three displayed reasons."""
    changed = [family for family,keys in FAMILIES.items() if any(not same(old[k], new[k]) for k in keys)]
    accepted = {}
    minima = [[] for _ in expected_route]
    for size in range(len(changed)+1):
        for family_names in combinations(changed, size):
            mask = sum(1 << list(FAMILIES).index(name) for name in family_names)
            combined = old.copy()
            for family in family_names:
                for key in FAMILIES[family]:
                    combined[key] = new[key]
            settings = expand(combined, inputs["product"])
            path,cents,flags = compute(inputs, settings, return_details=True)
            codes,_ = eligible(inputs,settings,path,flags)
            matches = (path==expected_route) & (cents==expected_cents) & np.all(codes==expected_slots,axis=1)
            minimal = matches.copy()
            for subset, previously_matched in accepted.items():
                if subset & mask == subset:
                    minimal &= ~previously_matched
            accepted[mask] = matches
            for row in np.flatnonzero(minimal):
                minima[row].append(mask)
    if any(not row or 0 in row for row in minima):
        raise ValueError("Changed reason or route lacks a nonempty sufficient policy change")
    return [tuple(row) for row in minima]


def add_family_patterns(result):
    """Aggregate exact, alternative-preserving evidence into disjoint portfolio and cell counts."""
    overall = Counter()
    overall_examples = {}
    for group,data in result["groups"].items():
        counts = {key:Counter() for key in ("all", *DECISIONS)}
        examples = {key:{} for key in counts}
        for app,trace_id in data["records"]:
            trace = result["traces"][trace_id]
            masks = tuple(trace["sufficient_family_masks"])
            decision = DECISIONS[ROUTE_DECISION[ROUTES.index(trace["baseline_path"])]]
            app_id = f"APP-{app:08d}"
            overall[masks] += 1
            overall_examples.setdefault(masks, (group,app_id))
            for bucket in ("all",decision):
                counts[bucket][masks] += 1
                examples[bucket].setdefault(masks,app_id)
        for key,counter in counts.items():
            bucket = data if key=="all" else data["cells"][key]
            bucket["family_patterns"] = [
                {"masks":list(k), "count":v, "example":examples[key][k]}
                for k,v in sorted(counter.items(),key=lambda item:(-item[1],item[0]))]
            if sum(counter.values()) != bucket["n"]:
                raise ValueError(f"Policy pattern census disagrees in {group} {key}")
    result["overall"]["family_patterns"] = [
        {"masks":list(k),"count":v,"group":overall_examples[k][0],"example":overall_examples[k][1]}
        for k,v in sorted(overall.items(),key=lambda item:(-item[1],item[0]))]
    if sum(overall.values()) != result["overall"]["n"]:
        raise ValueError("Policy pattern census disagrees at portfolio level")


def checked_reasons(cds, ledger):
    residuals,partitions,raw_only=field_census(ledger)
    m,sources,archived_routes,archived_cents,field_masks=load_archive(cds)
    policy=available_settings(cds)
    archived_slots=observed_slots(cds,m)
    selected = defaultdict(list)
    for group, app in residuals:
        selected[group].append(app-1)
    partial_inputs = {}
    verified_slots={}
    masks={}
    used=sorted({k for pair in m["groups"].values() for k in pair})
    by_source={}
    for k in used: by_source.setdefault(m["runSource"][k],[]).append(k)
    for source,runs in by_source.items():
        inputs=get_inputs(m,sources,source)
        for group,(left,right) in m["groups"].items():
            if m["runSource"][left] == source and group in selected:
                ix = np.asarray(sorted(selected[group]))
                selected[group] = ix
                partial_inputs[group] = {key:values[ix] for key,values in inputs.items()}
        for k in runs:
            config=expand(policy[m["runs"][k]],inputs["product"])
            route,cents,flags=compute(inputs,config,return_details=True)
            if not np.array_equal(route,archived_routes[k]) or not np.array_equal(cents,archived_cents[k]):
                raise ValueError(f"Factual routing mismatch in {m['runs'][k]}")
            slots,candidates=eligible(inputs,config,route,flags)
            assert_slots_match(slots, archived_slots[k], m["runs"][k])
            verified_slots[k]=slots
            masks[k]=candidates
    # Two controls leave the observed decision, principal and path unchanged.
    control_run=used[0]
    eligible_rows=np.flatnonzero(verified_slots[control_run][:,2])
    test_i=int(eligible_rows[0])
    original=verified_slots[control_run][test_i]
    for mutated in (original[[1,0,2]],np.array([original[0],original[1],0])):
        try:
            assert_slots_match(original.reshape(1,3),mutated.reshape(1,3),"deliberate corruption")
        except ValueError:
            continue
        raise ValueError("Reason corruption control not detected")
    result={"schema":1,"cds_revision":PIN,"paired_csv_sha256":LEDGER_HASH,"cohort_partitions":partitions,
            "equivalent_numeric_string_differences":raw_only,"groups":{},"overall":stats(),
            "source_checks":{"registered_pairs":len(m["groups"]),"unique_runs":len(used),
                "unique_run_applications":len(used)*50000,"ranked_slots_compared_per_pair_occurrence":3,
                "paired_endpoint_slots_compared":len(m["groups"])*2*50000*3,
                "observed_slot_mismatches":0,"corruption_controls_rejected":2},
            "reason_codes":CODES,"policy_family_bits":list(FAMILIES),"traces":[]}
    known_traces={}
    for group,(left,right) in sorted(m["groups"].items()):
        gs=stats()
        gs["cells"]={decision:stats() for decision in DECISIONS}
        gs["records"]=[]
        result["groups"][group]=gs
        is_residual=(ROUTE_DECISION[archived_routes[left]]==ROUTE_DECISION[archived_routes[right]]) & (archived_cents[left]==archived_cents[right]) & (field_masks[group]!=0)
        ids = np.flatnonzero(is_residual)
        if not len(ids):continue
        if not np.array_equal(ids,selected[group]):raise ValueError("Ledger and independent residual IDs differ")
        minima = sufficient_settings(partial_inputs[group],policy[m["runs"][left]],policy[m["runs"][right]],
            archived_routes[right,ids],archived_cents[right,ids],verified_slots[right][ids])
        for pos,i in enumerate(ids):
            app_int=int(i+1)
            app=f"APP-{app_int:08d}"
            expected,changes=residuals.pop((group,app_int))
            if any(field not in DETAIL_FIELDS for field in changes):raise ValueError("Unexpected numeric change")
            if expected != DECISIONS[ROUTE_DECISION[archived_routes[left,i]]]:raise ValueError(f"Decision mismatch {group} {app}")
            recomputed=[field for ix,field in enumerate(REASON_FIELDS) if verified_slots[left][i,ix]!=verified_slots[right][i,ix]]
            old_rt,new_rt=archived_routes[left,i],archived_routes[right,i]
            if old_rt!=new_rt:recomputed.append("decision_path")
            if RESOLUTIONS[old_rt]!=RESOLUTIONS[new_rt]:recomputed.append("decision_resolution_source")
            if tuple(recomputed)!=changes:raise ValueError(f"Ranked slot/route mismatch {group} {app}")
            for bucket in (result["overall"],gs,gs["cells"][expected]):record(bucket,changes,app)
            old_mask,new_mask=int(masks[left][i]),int(masks[right][i])
            signature=(old_mask,new_mask,int(old_rt),int(new_rt),minima[pos])
            if signature not in known_traces:
                known_traces[signature]=len(result["traces"])
                result["traces"].append({"baseline_eligible":[INDEX[x] for x in code_list(old_mask)],
                                         "challenger_eligible":[INDEX[x] for x in code_list(new_mask)],
                                         "baseline_path":ROUTES[old_rt],"challenger_path":ROUTES[new_rt],
                                         "sufficient_family_masks":list(minima[pos])})
            gs["records"].append([app_int,known_traces[signature]])
    if residuals or sum(partitions.values())!=1_000_000:raise ValueError("Incomplete partition")
    add_family_patterns(result)
    return result


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("cds",type=Path)
    parser.add_argument("--paired-csv",required=True,type=Path)
    parser.add_argument("--output",required=True,type=Path)
    args=parser.parse_args()
    if args.output.resolve().is_relative_to(args.cds.resolve()) or args.output.resolve()==args.paired_csv.resolve():
        parser.error("Choose an output separate from the source inputs")
    data=checked_reasons(args.cds,args.paired_csv)
    args.output.write_text(json.dumps(data,separators=(",",":"))+"\n",encoding="utf-8")
    print(json.dumps({**data["source_checks"],"cohort_partitions":data["cohort_partitions"],"overall":data["overall"]},indent=2))
