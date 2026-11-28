"""Build the 20 portfolio narratives and traceable application examples from CDS public exports.

Run with Python 3.10+ and an extracted CDS checkout. No third-party packages.
The original campaign 17.15 results control sourced dollar measures and rates.
The compact source stores one applicant profile for each Module 1 source and
separate policy decisions for each Module 2 run.
"""
import argparse
import csv
import gzip
import hashlib
import json
from collections import Counter, defaultdict
from decimal import Decimal
from pathlib import Path

OFFERS = {"APPROVE", "COUNTEROFFER"}
LABELS = {"APPROVE":"approval", "COUNTEROFFER":"counteroffer", "MANUAL_REVIEW":"manual review", "DECLINE":"decline"}
PRODUCTS = {
    "AUTO_LOAN":"auto loans", "HELOC":"home equity lines",
    "UNSECURED_PERSONAL_LOAN":"unsecured personal loans", "MORTGAGE":"mortgages",
    "REVOLVING_LINE":"revolving lines",
}
SPECIAL = {"CG02":37759, "CG18":40465}


def money(value):
    return f"${value:,.2f}"


def effect(value):
    return "rose" if value>0 else "fell"


def million(value):
    return f"${abs(value)/Decimal(1_000_000):,.2f} million"


def load_qa(repo):
    files = list(repo.glob("Module_2*/v1.0/tests/review_queries/campaign/*_17.15_QA_*.csv"))
    if len(files)!=1:
        raise ValueError("Expected one campaign 17.15 control CSV")
    with files[0].open(encoding="utf-8-sig", newline="") as f:
        rows = list(csv.DictReader(f))
    result = {r["comparison_group_id"]:r for r in rows}
    if len(result)!=20 or len(result)!=len(rows):
        raise ValueError("Expected 20 distinct registered portfolio comparisons")
    return result


def collect(repo):
    data = repo/"site/data/full"
    manifest = json.loads((data/"manifest.json").read_bytes())
    qa = load_qa(repo)
    if set(manifest["groups"])!=set(qa):
        raise ValueError("Manifest and control group IDs differ")
    src = {f:i for i,f in enumerate(manifest['sourceFields'])}
    out = {f:i for i,f in enumerate(manifest['outcomeFields'])}
    campaigns = {}
    index = []
    for group,(a,b) in sorted(manifest['groups'].items()):
        if manifest["runSource"][a]!=manifest["runSource"][b]:
            raise ValueError(f"{group} has different input populations")
        if [manifest["runs"][a],manifest["runs"][b]] != [qa[group]["baseline_module2_run_id"],qa[group]["challenger_module2_run_id"]]:
            raise ValueError("Source run mapping differs from campaign control")
        state = {
            "transitions":Counter(), "products":defaultdict(Counter),
            "examples":{}, "gained":0, "lost":0,
        }
        campaigns[group]=state
        index.append((group,a,b,manifest['runSource'][a],state))
    expected=1
    for spec in manifest["shards"]:
        packed=(data/spec["file"]).read_bytes()
        if hashlib.sha256(packed).hexdigest()!=spec["sha256"]:
            raise ValueError(f"Shard digest differs: {spec['file']}")
        shard=json.loads(gzip.decompress(packed))
        if expected!=shard['first'] or shard['first']!=spec['first'] or len(shard['rows'])!=spec['last']-spec['first']+1:
            raise ValueError("Unexpected application sequence")
        words=shard['words']
        for seq, (sources, source_refs, outcomes, outcome_refs) in enumerate(shard["rows"],expected):
            for group,a,b,source_number,state in index:
                left=outcomes[outcome_refs[a]]
                right=outcomes[outcome_refs[b]]
                before=words[left[out['outcome']]]
                after=words[right[out['outcome']]]
                source=sources[source_refs[source_number]]
                product=words[source[src['product']]]
                p=state['products'][product]
                p['eligible']+=1
                p['decisions_changed']+=before!=after
                gained=before not in OFFERS and after in OFFERS
                lost=before in OFFERS and after not in OFFERS
                p['gained']+=gained
                p['lost']+=lost
                state['gained']+=gained
                state['lost']+=lost
                state['transitions'][before,after]+=1
                transition=(before,after)
                chosen=seq==SPECIAL.get(group)
                if (before!=after and transition not in state['examples']) or chosen:
                    item={
                        "id":f"APP-{seq:08}", "baseline":before,"challenger":after,
                        "product":product, "request":source[src['request']],
                        "principal":[left[out['approved']],right[out['approved']]],
                        "reason":[words[x[out['primary']]] if x[out['primary']] is not None else None for x in (left,right)]
                    }
                    state['examples'][transition]=item
                    if chosen:
                        state["featured"]=item
        expected+=len(shard['rows'])
    if expected!=manifest["applications"]+1:
        raise ValueError("Incomplete application sequence")
    return qa, campaigns


def narrative(group, qa, state):
    rows=state["transitions"]
    n=sum(rows.values())
    if n!=int(qa["matched_application_id_count"]) or n!=50000:
        raise ValueError(f"{group} coverage mismatch")
    before=sum(c for (l,r),c in rows.items() if l in OFFERS)
    after=sum(c for (l,r),c in rows.items() if r in OFFERS)
    net=after-before
    gained=state['gained']
    lost=state['lost']
    if net!=gained-lost or net!=Decimal(qa["delta_simulated_offer_exposure_rate"])*n:
        raise ValueError(f"{group} offer totals disagree with control")
    if before!=Decimal(qa["baseline_simulated_offer_exposure_rate"])*n or after!=Decimal(qa["challenger_simulated_offer_exposure_rate"])*n:
        raise ValueError(f"{group} individual offer rates differ from 17.15")
    shifts=[(c,l,r) for (l,r),c in rows.items() if l!=r]
    changes=sum(c for c,_,_ in shifts)
    count,from_label,to_label=max(shifts)
    portfolios=[]
    for name,m in sorted(state['products'].items()):
        denominator=m["eligible"]
        portfolios.append({"name":name,"eligible":denominator,
                           "decisions_changed":m['decisions_changed'],
                           "gained":m['gained'],"lost":m['lost'],
                           "change_rate":m['decisions_changed']/denominator})
    if sum(x['eligible'] for x in portfolios)!=n or sum(x['decisions_changed'] for x in portfolios)!=changes:
        raise ValueError("Product subtotals do not reconcile")
    highest=max(portfolios,key=lambda x:(x['change_rate'],x['decisions_changed'],x['name']))
    label=PRODUCTS.get(highest['name'],highest['name'].lower().replace('_',' '))
    concentration=(f"{label.capitalize()} had the highest decision-change rate at {highest['change_rate']:.1%} "
        f"({highest['decisions_changed']:,} of {highest['eligible']:,} applications).")
    amount=Decimal(qa['delta_total_approved_amount'])
    loss=Decimal(qa['delta_total_approved_expected_loss_amount'])
    if not net and not gained and not lost:
        headline=f"All {changes:,} changed decisions moved from manual review to decline."
        assert count==changes and (from_label,to_label)==("MANUAL_REVIEW","DECLINE")
    elif net>0 and amount<0:
        headline=f"{net:,} more applicants received offers as total offered dollars fell."
    elif group in {"CG02","CG09"}:
        headline=f"Growth moved {rows['MANUAL_REVIEW','APPROVE']:,} applications directly from review to approval."
    elif group in {"CG01","CG10","CG12"}:
        headline=f"Tighter risk screening moved {rows['MANUAL_REVIEW','DECLINE']:,} applications from review to decline."
    elif group in {"CG03","CG07","CG08"}:
        headline=f"Tighter affordability limits sent {rows['APPROVE','MANUAL_REVIEW']:,} baseline approvals to review."
    elif group=="CG20":
        headline=f"Growth in high-balance offers came from {rows['MANUAL_REVIEW','COUNTEROFFER']:,} reviews that became counteroffers."
    else:
        headline=f"{rows['COUNTEROFFER','MANUAL_REVIEW']:,} baseline counteroffers moved to review."
    if gained or lost:
        move=(f"{changes:,} final decisions changed. "
              f"{gained:,} applications gained an offer and {lost:,} lost one, "
              f"leaving {abs(net):,} {'more' if net>0 else 'fewer'} offers overall.")
    else:
        move=(f"Both policies offered credit on the same {before:,} applications. "
              "The challenger resolved those changed review cases as declines.")
    if amount or loss:
        exposure=(f"Total offered dollars {effect(amount)} by {million(amount)}. "
                  f"Modeled expected loss on those offers {effect(loss)} by {million(loss)}.")
    else:
        exposure="Total offered dollars and modeled expected loss on the offers were unchanged."
    sample=state.get('featured') or state['examples'][from_label,to_label]
    term_a,term_b=sample['principal']
    def action(outcome,amount):
        if outcome=="APPROVE":
            return f"approved {money(amount)}"
        if outcome=="COUNTEROFFER":
            return f"proposed a {money(amount)} counteroffer"
        if outcome=="MANUAL_REVIEW":
            return "sent the application to manual review"
        return "declined the application"
    sample['description']=(f"The applicant requested {money(sample['request'])}. The baseline "
        f"{action(sample['baseline'],term_a)}. The challenger {action(sample['challenger'],term_b)}.")
    sample['selection']=("Featured application" if 'featured' in state else "Lowest application ID in the most frequent changed-decision transition")
    return {
        'headline':headline,'movement':move,'concentration':concentration,'exposure':exposure,
        'example':sample,'primary_transition':{'from':from_label,'to':to_label,'count':count},
        'product':highest,'products':portfolios,
        'numbers':{'matched':n,'decisions_changed':changes,'baseline_offers':before,
                   'challenger_offers':after,'gained':gained,'lost':lost,'net':net,
                   'amount_delta':str(amount),'modeled_loss_delta':str(loss)},
        'comparison':qa['comparison_set_name']
    }


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('cds_repo',type=Path)
    parser.add_argument('--output',required=True,type=Path)
    args=parser.parse_args()
    qa, sources=collect(args.cds_repo)
    output={k:narrative(k,qa[k],s) for k,s in sources.items()}
    args.output.write_text(json.dumps(output,indent=2,ensure_ascii=False)+'\n',encoding='utf-8')


if __name__=='__main__':
    main()
