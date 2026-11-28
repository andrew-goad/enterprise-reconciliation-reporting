"""Independent validation for the frozen 20-pair CDS reconciliation exhibit.

Usage: python independent_campaign_check.py PATH_TO_CDS --output receipt.json
Inputs are the public CDS archive manifest, compressed shards, original SQL
campaign exports, and the run-by-product/score-band segment evidence CSV.
Python standard library only. No hosted services or modeled outcomes are used.
"""
import argparse
import csv
from collections import Counter, defaultdict
from decimal import Decimal
import gzip
import hashlib
import json
from pathlib import Path

CATEGORIES = ("APPROVE", "COUNTEROFFER", "MANUAL_REVIEW", "DECLINE")
OFFER = set(CATEGORIES[:2])
RATES = ("approval_rate", "counteroffer_rate", "manual_review_rate", "decline_rate")
SEGMENT_COUNTS = ("approval_count", "counteroffer_count", "manual_review_count", "decline_count")
FIELDS = ("outcome", "approved", "approvedEL", "payment", "pti", "primary",
          "secondary", "tertiary", "path", "resolution")
MONEY = ("requested_amount", "requested_expected_loss_amount", "approved_amount",
         "approved_expected_loss_amount")


def demand(value, label):
    if not value:
        raise ValueError(f"Reconciliation failed: {label}")


def unique_csv(folder, glob):
    files = list(folder.rglob(glob))
    demand(len(files) == 1, f"unique {glob} source")
    with files[0].open(encoding="utf-8-sig", newline="") as stream:
        return list(csv.DictReader(stream)), files[0]


def sha(data):
    return hashlib.sha256(data).hexdigest()


def new_pair():
    return {"pairs": 0, "category": Counter(), "fields": Counter(), "any": 0,
            "gained": 0, "lost": 0, "examples": {}, "segments": defaultdict(Counter)}


def json_record(row, group, application, source, words, left, right, fields):
    syms = (0, 5, 6, 7, 8, 9)
    def decode(cells):
        return {f: words[value] if i in syms and value is not None else value
                for i, (f, value) in enumerate(zip(FIELDS, cells))}
    return {"group":group, "application": application, "product":words[source[0]],
            "band":words[source[1]], "requested_amount":source[5],
            "baseline":decode(left), "challenger":decode(right),
            "changed_fields":list(fields)}


def audit(repo):
    archive = repo / "site" / "data" / "full"
    files = {}
    def read(glob):
        rows, f = unique_csv(repo, glob)
        files[f.relative_to(repo).as_posix()] = sha(f.read_bytes())
        return rows
    manifest_path = archive / "manifest.json"
    data = manifest_path.read_bytes()
    files[manifest_path.relative_to(repo).as_posix()] = sha(data)
    manifest = json.loads(data)
    groups, runs = manifest["groups"], manifest["runs"]
    demand(len(groups)==20 and len(runs)==39 and len(set(runs))==39,
           "20 registered groups and 39 unique campaign runs")
    demand(manifest["outcomeFields"] == list(FIELDS), "projection order")
    demand(manifest["sourceFields"]==["product","band","score","income","dti","request","payment","pti","pd","lgd","requestEL"],"source order")
    checks = [("17.12",read("*17.12*campaign.csv")), ("17.13",read("*17.13*campaign.csv")),
              ("17.15",read("*17.15*campaign.csv"))]
    for check_name, rows in checks:
        demand(len(rows)==len(groups) and {r["comparison_group_id"] for r in rows} == set(groups),check_name+" group coverage")
        for row in rows:
            g = row["comparison_group_id"]
            indices=groups[g]
            demand([runs[i] for i in indices]==[row["baseline_module2_run_id"],row["challenger_module2_run_id"]], g+" run mapping")
            demand(manifest["runSource"][indices[0]]==manifest["runSource"][indices[1]], g+" common lineage")
            if check_name=="17.13":
                demand(all(int(v)==0 for k,v in row.items() if k.endswith("mismatch_count")),g+" zero original source mismatch counts")
                demand(int(row["matched_application_count"])==50000,g+" matched source count")
            else:
                demand(int(row["matched_application_id_count"])==50000 and int(row["challenger_only_application_id_count"])==0 and int(row["baseline_only_application_id_count"])==0,g+" key coverage")
    group_sql = {x["comparison_group_id"]:x for x in checks[2][1]}
    execs = read("*17.14*campaign.csv")
    strata = read("*OUTPUT_strategy_run_segment_evidence_summary.csv")
    demand(len(execs)==39 and len(strata)==975,"all campaign and segment output rows")
    reg = read("*OUTPUT_strategy_comparison_campaign_registry.csv")
    demand(len(reg)==20 and {r["comparison_group_id"] for r in reg}==set(groups),"registry cardinality")
    summary={g:new_pair() for g in sorted(groups)}
    segment_totals=defaultdict(Counter)
    found_ids=set()
    for shard in manifest["shards"]:
        packet=(archive/shard["file"]).read_bytes()
        demand(len(packet)==shard["bytes"] and sha(packet)==shard["sha256"],"compressed data fingerprint: "+shard["file"])
        raw=gzip.decompress(packet)
        demand(sha(raw)==shard["uncompressedSha256"],"expanded shard fingerprint")
        blob=json.loads(raw,parse_float=Decimal)
        words=blob["words"]; first=blob["first"]
        demand(first==shard["first"] and len(blob["rows"])==shard["last"]-first+1,"shard range")
        for application,(source_vectors,source_refs,decision_vectors,decision_refs) in enumerate(blob["rows"],first):
            demand(application not in found_ids,"duplicate application position"); found_ids.add(application)
            demand(len(decision_refs)==len(runs) and len(source_refs)==len(manifest["sources"]),"every subject has all required projections")
            current=[]
            for ix,run in enumerate(runs):
                source=source_vectors[source_refs[manifest["runSource"][ix]]]
                values=decision_vectors[decision_refs[ix]]
                category=words[values[0]]
                demand(category in CATEGORIES,"known final outcome")
                product,band=words[source[0]],words[source[1]]
                total=segment_totals[(run,product,band)]
                total[category]+=1
                for name, value in zip(MONEY,(source[5],source[10],values[1],values[2])):
                    total[name]+=value if value is not None else 0
                current.append((source,values,category,product,band))
            for group,(li,ri) in groups.items():
                lsource,left,lc,prod,band=current[li]
                rsource,right,rc,_,_=current[ri]
                demand(lsource==rsource,group+" source projection consistency")
                row=summary[group]
                row["pairs"]+=1;row["category"][lc+" -> "+rc]+=1
                changed = tuple(f for f,x,y in zip(FIELDS,left,right) if x!=y)
                row["fields"].update(changed)
                any_change=bool(changed)
                gain=lc not in OFFER and rc in OFFER
                loss=lc in OFFER and rc not in OFFER
                row["any"]+=any_change; row["gained"]+=gain; row["lost"]+=loss
                for key in ("product:"+prod, "band:"+band):
                    sub=row["segments"][key]
                    sub["population"]+=1
                    sub["decision_changed"]+= lc!=rc
                    sub["any_changed"]+=any_change
                    sub["gained"]+=gain; sub["lost"]+=loss
                case=("gained" if gain else "lost" if loss else "outcome_changed" if lc!=rc else
                      "terms_or_reasons_only" if any_change else "identical")
                if case not in row["examples"]:
                    row["examples"][case] = json_record(row, group, f"APP-{application:08d}",lsource,words,left,right,changed)
    demand(found_ids==set(range(1,50001)),"contiguous 50,000 distinct IDs")
    registered_segments=set()
    worst_currency_error=Decimal(0)
    allruns=defaultdict(Counter)
    for s in strata:
        key=(s["module2_run_id"],s["product_type_policy_key"],s["score_band_policy_key"])
        demand(key not in registered_segments,"unique historical product/score stratum")
        registered_segments.add(key)
        observed=segment_totals[key]
        demand(sum(observed[o] for o in CATEGORIES)==int(s["applications"]),str(key)+" denominator")
        for cat,col in zip(CATEGORIES,SEGMENT_COUNTS):
            demand(observed[cat]==int(s[col]),f"{key} {cat}")
        demand(observed["APPROVE"]+observed["COUNTEROFFER"]==int(s["offer_count"]),f"{key} offered")
        for label in MONEY:
            residual=abs(observed[label]-Decimal(s["total_"+label]))
            worst_currency_error=max(worst_currency_error,residual)
            demand(residual < Decimal("0.005"), f"{key} {label} source precision: {residual}")
        allruns[key[0]].update(observed)
    demand(registered_segments==set(segment_totals),"all run-by-segment rows accounted for")
    for row in execs:
        run=row["module2_run_id"];tot=allruns[run]
        denominator=sum(tot[k] for k in CATEGORIES)
        demand(denominator==int(row["applications"])==50000,run+" denominator")
        for category,rate in zip(CATEGORIES,RATES):
            demand(Decimal(row[rate])*denominator==tot[category],run+" "+rate)
        for field in MONEY:
            demand(abs(tot[field]-Decimal(row["total_"+field]))<Decimal(".005"),run+" "+field)
    recorded={}
    for group,pair in summary.items():
        base,chall=(runs[ix] for ix in groups[group]); row=group_sql[group]
        l=allruns[base];r=allruns[chall]; n=pair["pairs"]
        demand(n==50000,group+" paired rows")
        for category,rate in zip(CATEGORIES,RATES):
            demand(r[category]-l[category]==Decimal(row["delta_"+rate])*n,group+" original delta "+rate)
            demand(sum(v for k,v in pair["category"].items() if k.startswith(category+" -> "))==l[category] and
                   sum(v for k,v in pair["category"].items() if k.endswith(" -> "+category))==r[category],group+" matrix marginals")
        net=pair["gained"]-pair["lost"]
        demand(Decimal(row["delta_simulated_offer_exposure_rate"])*n==net,group+" net offer reconciliation")
        for field in MONEY[2:]:
            demand(abs(r[field]-l[field]-Decimal(row["delta_total_"+field]))<Decimal(".005"),group+" amount delta "+field)
        fields=pair["fields"]
        source_names=set(manifest["sourceFields"])
        demand(0<=fields["outcome"]<=pair["any"]<=n,group+" nested event counts")
        demand(pair["gained"]+pair["lost"]<=fields["outcome"],group+" offer change must imply decision change")
        for grain in ("product:","band:"):
            bins=[v for k,v in pair["segments"].items() if k.startswith(grain)]
            demand(sum(x["population"] for x in bins)==n and sum(x["gained"]-x["lost"] for x in bins)==net,group+" segment marginal")
        amt=r["approved_amount"]-l["approved_amount"]
        el=r["approved_expected_loss_amount"]-l["approved_expected_loss_amount"]
        recorded[group]={"baseline":base,"challenger":chall,"applications":n,"decision_changed":fields["outcome"],"any_changed":pair["any"],
            "gained":pair["gained"],"lost":pair["lost"],"net":net,"gross":pair["gained"]+pair["lost"],
            "baseline_offers":l["APPROVE"]+l["COUNTEROFFER"],"challenger_offers":r["APPROVE"]+r["COUNTEROFFER"],
            "approved_amount_delta":str(amt.quantize(Decimal("0.01"))),"approved_expected_loss_delta":str(el.quantize(Decimal("0.01"))),
            "field_mismatches":{f:fields[f] for f in FIELDS},"transition_matrix":dict(sorted(pair["category"].items())),
            "segments":dict(sorted(pair["segments"].items())),"examples":pair["examples"]}
    participants={runs[i] for pair in groups.values() for i in pair}
    all_ratios={k:sum(group[k] for group in recorded.values()) for k in ('applications','decision_changed','any_changed','gained','lost','net','gross')}
    return {"scope":"Historical synthetic campaign, final imported observations, twenty registered comparison groups. Eight standalone runs are audited as archive totals but are not paired. Each group has 50,000 applications. Counts pooled across groups are application-pair observations.",
         "product_and_score_band_control_rows":len(strata),"run_controls":len(execs),"represented_applications":len(found_ids),
         "archived_rows":len(found_ids)*len(runs),"distinct_paired_runs":len(participants),"unpaired_runs":sorted(set(runs)-participants),
         "worst_segment_monetary_absolute_error":str(worst_currency_error),"inputs":files,"groups":recorded,"campaign_pair_observations":all_ratios}

if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("cds",type=Path)
    parser.add_argument("--output",type=Path,required=True)
    args=parser.parse_args()
    receipt=audit(args.cds)
    args.output.write_text(json.dumps(receipt,indent=2,default=str,sort_keys=True)+"\n")
    print(json.dumps(receipt['campaign_pair_observations']))
