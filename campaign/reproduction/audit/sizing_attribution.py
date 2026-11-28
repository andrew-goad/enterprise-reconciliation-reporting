"""Explain conditional economics by holding the applicant and the recorded referral fixed."""
from collections import Counter
from itertools import combinations

FAMILIES = (
    ("amount", "product amount limit", ("product_max_approved_amount",)),
    ("payment", "payment-to-income target", ("counteroffer_target_pti",)),
    ("loss", "modeled-loss budget", ("product_approved_el_cap",)),
    ("floor", "minimum viable offer", ("product_min_approved_amount","product_min_counteroffer_pct","product_max_exposure_reduction_pct")),
    ("rounding", "rounding increment", ("approved_amount_rounding_increment",)),
    ("permission", "permission to offer less", ("counteroffer_allowed_flag",)),
    ("destination", "failed-test destination", ("failed_counteroffer_resolution",)),
)
LABELS = {k:label for k,label,_ in FAMILIES}
def active(old,new):
    return tuple(i for i,(_,_,keys) in enumerate(FAMILIES) if any(old[k]!=new[k] for k in keys))

def minimal(source, a, b, old, new, varying):
    """All minimal sufficient subsets for the challenger's (final outcome, exposure) after referral.

    Compose the exact fixed-app caps/floors calculated by verify_sizing.recalculate.
    Under zero modeled risk, CDS falls back to the chosen product cap for its loss cap.
    """
    zero_risk=source["pd"]*source["lgd"]<=0
    req=source["request"]
    terms=((a["product_cap_amount"],b["product_cap_amount"]),
           (a["payment_cap_amount"],b["payment_cap_amount"]),(a["loss_cap_amount"],b["loss_cap_amount"]),
           (a["floor"],b["floor"]),(a["rounding_increment"],b["rounding_increment"]),
           (old["counteroffer_allowed_flag"],new["counteroffer_allowed_flag"]),
           (old["failed_counteroffer_resolution"],new["failed_counteroffer_resolution"]))
    def outcome(mask):
        product,payment,loss,floor,step,allowed,route=(v[bool(mask&(1<<i))] for i,v in enumerate(terms))
        size=(min(product,payment,product if zero_risk else loss)//step)*step
        if allowed and 0<size<req and size>=floor:return ("COUNTEROFFER",size)
        return (route,0 if route=="DECLINE" else None)
    target=outcome(127)
    if target==outcome(0):return ()
    sufficient=[]
    for length in range(1,len(varying)+1):
        for group in combinations(varying,length):
            mask=sum(1<<i for i in group)
            if any(mask&prior==prior for prior,_ in sufficient):continue
            if outcome(mask)==target:
                sufficient.append((mask, tuple(FAMILIES[i][0] for i in group)))
    if not sufficient:raise ValueError("No exact setting combination reproduced the challenger result")
    return tuple(combo for _,combo in sufficient)

def new_counts():
    return {"both_tested":0,"changed":0,"baseline_only":0,"challenger_only":0,"patterns":Counter(),"examples":{}}

def record(s, a, b, combos, app):
    if a and b:
        s["both_tested"]+=1
        if combos:
            s["changed"]+=1
            s["patterns"][combos]+=1
            s["examples"].setdefault(combos,app)
    elif a:s["baseline_only"]+=1
    elif b:s["challenger_only"]+=1

def pretty(combos):
    return " or ".join(" + ".join(LABELS[k] for k in combo) for combo in combos)

def summary(s):
    ranked=[{"sufficient_bundles":[list(p) for p in pattern], "applications":n, "example":s["examples"][pattern]}
            for pattern,n in sorted(s["patterns"].items(),key=lambda row:(-row[1],row[0]))]
    if sum(r["applications"] for r in ranked)!=s["changed"]:raise ValueError("Attribution partition")
    out={k:v for k,v in s.items() if k not in ("patterns","examples")}
    out["unchanged"]=s["both_tested"]-s["changed"]
    out["patterns"]=ranked
    if ranked:
        r=ranked[0];bundles=r["sufficient_bundles"]
        if len(bundles)==1 and len(bundles[0])==1:
            action=f"changing the {LABELS[bundles[0][0]]} alone reproduced"
        elif len(bundles)==1:
            action="changing the "+ " and ".join(LABELS[k] for k in bundles[0])+" together reproduced"
        else:
            action="alternative changes ("+pretty(bundles)+") each reproduced"
        out["explanation"]=(f"Among {out['changed']:,} applications whose tested amount or decision changed, "
                            f"{action} the challenger's exact decision and amount for {r['applications']:,}.")
    return out
