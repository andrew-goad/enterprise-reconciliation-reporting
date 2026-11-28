"""Native cross-check of application rule labels using the original CDS PostgreSQL stages 2–6.

Usage: python reproduction/audit/check_postgres_policy_labels.py PINNED_CDS --kit . --pg-bin /path/to/postgresql/bin
The original Module 1 gate expressions reconstruct the four omitted fields from the archived band and seed.
Creates a disposable local database. Requires PostgreSQL initdb and postgres executables.
"""
import argparse
import base64
import csv
import gzip
import itertools
import json
import re
import struct
import subprocess
import tempfile
from collections import Counter, defaultdict
from decimal import Decimal
from pathlib import Path

from verify_sizing import MANIFEST_SHA, PARAM_SHA, checked

SQL_HASH="5620d2e6b309c06000364b95a8c20cb2b141853b9cfc61faf29c9d741a83cf07"
MAP={"product":"product_type_policy_key","band":"score_band","score":"credit_score","income":"annual_income",
     "dti":"debt_to_income_ratio","request":"requested_amount","payment":"requested_monthly_payment_proxy",
     "pti":"requested_payment_to_income_ratio","pd":"estimated_pd","lgd":"estimated_lgd","requestEL":"requested_expected_loss_amount"}
TYPES={"gid":"text","test_key":"text","product_type_policy_key":"text","score_band":"text",
       "major_derogatory_flag":"boolean","bankruptcy_flag":"boolean","delinquency_count_12m":"int",
       "app":"int","mask":"int"}
GATES=("utilization_rate","major_derogatory_flag","bankruptcy_flag","delinquency_count_12m")
ROUTE_FIELDS=("outcome","path","resolution","approved")

# Each public stable-state explanation identifies an observed sufficient supporting condition.
# Test it against native stage outputs on each side. Several conditions can hold simultaneously.
WITNESSES=[
("the full request met the approval rules","decision_path='APPROVE_AS_REQUESTED' AND clean_approval_candidate_flag"),
("the request or product limit set the feasible counteroffer ceiling","decision_path='COUNTEROFFER_FEASIBLE' AND counteroffer_product_cap_amount=counteroffer_raw_max_feasible_amount"),
("the payment target set the feasible counteroffer ceiling","decision_path='COUNTEROFFER_FEASIBLE' AND counteroffer_pti_target_amount=counteroffer_raw_max_feasible_amount"),
("the expected-loss cap set the feasible counteroffer ceiling","decision_path='COUNTEROFFER_FEASIBLE' AND counteroffer_el_cap_amount=counteroffer_raw_max_feasible_amount"),
("the smaller offer rounded below the minimum viable amount","decision_path LIKE 'COUNTEROFFER_NOT_FEASIBLE_%' AND counteroffer_rounded_amount<counteroffer_min_viable_amount"),
("the smaller offer would have equaled the original request","decision_path LIKE 'COUNTEROFFER_NOT_FEASIBLE_%' AND counteroffer_rounded_amount=requested_amount"),
("the smaller offer failed the remaining feasibility tests","decision_path LIKE 'COUNTEROFFER_NOT_FEASIBLE_%' AND NOT counteroffer_feasibility_pass_flag"),
("a bankruptcy flag triggered the hard stop","decision_path='HARD_POLICY_STOP' AND bankruptcy_policy_stop_flag"),
("a major derogatory flag triggered the hard stop","decision_path='HARD_POLICY_STOP' AND major_derogatory_policy_stop_flag"),
("the recent delinquency count triggered the hard stop","decision_path='HARD_POLICY_STOP' AND severe_delinquency_policy_stop_flag"),
("estimated default risk reached the decline cutoff","decision_path='SEVERE_SYNTHETIC_RISK' AND synthetic_risk_decline_trigger_flag"),
("debt relative to income reached the decline cutoff","decision_path='SEVERE_DTI_CAPACITY' AND dti_decline_trigger_flag"),
("an amount below the product minimum routed the request to review","decision_path='SEVERE_REQUESTED_STRUCTURE_REVIEW' AND requested_exposure_below_product_minimum_flag"),
("extreme requested exposure routed the request to review","decision_path='SEVERE_REQUESTED_STRUCTURE_REVIEW' AND requested_exposure_extreme_flag"),
("a severe requested payment or loss routed the request to review","decision_path='SEVERE_REQUESTED_STRUCTURE_REVIEW' AND (requested_pti_decline_trigger_flag OR requested_el_decline_trigger_flag)"),
("estimated default risk was in the review band","decision_path='MANUAL_REVIEW_CANDIDATE' AND synthetic_risk_review_band_flag"),
("the requested payment triggered review","decision_path='MANUAL_REVIEW_CANDIDATE' AND requested_pti_review_trigger_flag"),
("debt relative to income triggered review","decision_path='MANUAL_REVIEW_CANDIDATE' AND dti_review_trigger_flag"),
("the expected loss on the request triggered review","decision_path='MANUAL_REVIEW_CANDIDATE' AND requested_el_review_trigger_flag"),
("a mixed credit profile triggered review","decision_path='MANUAL_REVIEW_CANDIDATE' AND manual_review_mixed_signal_trigger_flag"),
("a value near a policy cutoff triggered review","decision_path='MANUAL_REVIEW_CANDIDATE' AND manual_review_borderline_trigger_flag"),
("additional credit or utilization signals triggered review","decision_path='MANUAL_REVIEW_CANDIDATE' AND supplemental_behavioral_review_trigger_flag"),
("the remaining review rules kept the case open","decision_outcome='MANUAL_REVIEW'")
]
def witness_sql():
    return "to_json(array_remove(ARRAY["+ ",".join(f"CASE WHEN {sql} THEN {i} END" for i,(_,sql) in enumerate(WITNESSES))+"],NULL))"
def observed_witnesses(rule):
    text=rule["detail"]
    if text.startswith("Under both settings, "):
        a=b=text.split("Under both settings, ")[1].split(".")[0]
    else:
        a=text.split("Under baseline, ")[1].split(".")[0];b=text.split("Under challenger, ")[1].split(".")[0]
    names=[n for n,_ in WITNESSES]
    return names.index(a),names.index(b)

def parse_sets(text,group):
    return sorted(tuple(sorted(f for f in group["tested_policy_families"] if f in term)) for term in text.lower().split(" or "))

def reader_sets(rule,group,decision_only):
    detail=rule["detail"]
    label=rule["label"]
    lead,flag,last=label.partition(" (decision alone: ")
    if decision_only and flag:
        headline=last.removesuffix(")")
        prose=detail.split("alternatives: ")[-1].split(". The exact")[0]
    else:
        headline=lead.split(": ",1)[1] if lead.startswith("Alternative policy changes") else lead.split(" reproduced the ")[0]
        prose=detail.split("Starting with the baseline settings, ")[1].split(" reproduced the challenger")[0]
    return parse_sets(headline,group),parse_sets(prose,group)

def req(ok,msg):
    if not ok:raise ValueError(msg)

def replace_once(s,old,new):
    req(s.count(old)==1,"Unexpected pinned SQL adapter location: "+old)
    return s.replace(old,new)

def sql_stages(cds):
    path=next(cds.glob("Module_2*/v1.0/src/*.sql"))
    src=checked(path,SQL_HASH,text=True).decode("utf8").replace("\r\n","\n")
    src=re.sub(r"/\*.*?\*/"," ",src,flags=re.S)
    src=re.sub(r"--[^\n]*"," ",src)
    stages=[re.search(r"CREATE TEMP TABLE tmp_m2_stage_"+str(i)+r"_\w+\s+.*?;",src,re.S).group() for i in range(2,7)]
    # Change only the original single-active-setting lookup into an equivalent per-scenario join.
    # The original segment, rule, routing, sizing and resolution expressions are executed directly.
    stages[0]=replace_once(stages[0],"LIMIT 1","")
    stages[0]=replace_once(stages[0],"ON TRUE","ON p.test_key=s.test_key")
    stages[0]=replace_once(stages[0],"ON pp.product_type = s.product_type_policy_key","ON pp.test_key=s.test_key AND pp.product_type=s.product_type_policy_key")
    stages[1]=replace_once(stages[1],"CROSS JOIN (","JOIN (")
    stages[1]=replace_once(stages[1],"LIMIT 1","")
    stages[1]=replace_once(stages[1],"SELECT\n            counteroffer_strategy_variant","SELECT test_key,\n            counteroffer_strategy_variant")
    stages[1]=replace_once(stages[1],") p\n",") p ON p.test_key=ec.test_key\n")
    stages[4]=replace_once(stages[4],"LIMIT 1","")
    stages[4]=replace_once(stages[4],"SELECT\n        failed_counteroffer_resolution","SELECT test_key,\n        failed_counteroffer_resolution")
    stages[4]=replace_once(stages[4],"CROSS JOIN active_strategy_params p","JOIN active_strategy_params p ON p.test_key=et.test_key")
    return stages

def input_sample(cds,model):
    root=cds/"site/data/full";m=json.loads(checked(root/"manifest.json",MANIFEST_SHA))
    codes={g:struct.unpack("<50000H",base64.b64decode(v["app_codes"])) for g,v in model["groups"].items()}
    chosen={};strata=set();symbol=set(m["symbolFields"]);lookup=defaultdict(int)
    for spec in m["shards"]:
        sh=json.loads(gzip.decompress(checked(root/spec["file"],spec["sha256"])),parse_float=Decimal)
        words=sh["words"]
        for i,(p,ps,obs,os) in enumerate(sh["rows"],sh["first"]):
            for gid,(l,r) in m["groups"].items():
                code=codes[gid][i-1];rows=[obs[os[side]] for side in (l,r)]
                paths=tuple(words[v[8]] for v in rows)
                if paths[0]!=paths[1]:strata.add((gid,*paths))
                tests=[(gid,"rule",code)]
                if paths[0]!=paths[1]:tests.append((gid,"route",*paths))
                if (gid=="CG02" and i in (11,98)) or (gid=="CG20" and i==1):tests.append((gid,"anchor",i))
                if gid=="CG02" and words[rows[0][0]]=="COUNTEROFFER" and words[rows[1][0]]=="APPROVE":
                    tests.append((gid,"complete_opening_cohort",i))
                missing=[k for k in tests if k not in lookup]
                if not missing:continue
                for k in missing:lookup[k]=i
                def unpack(fields,raw):
                    return {k:words[v] if k in symbol and v is not None else v for k,v in zip(fields,raw,strict=True)}
                selected_records=[unpack(m["outcomeFields"],row) for row in rows]
                source=m["runSource"][l]
                profile=unpack(m["sourceFields"],p[ps[source]])
                chosen[gid,i]={"source":m["sources"][source],"code":code,"profile":profile,
                               "endpoints":[tuple(r[k] for k in ROUTE_FIELDS) for r in selected_records]}
    return chosen,strata

def native_gates(cds):
    digest="ae9875d8f4a23eef2441bb6948ab5d71270bafebb086322d8db67711347e42f4"
    raw=checked(next(cds.glob("Module_1*/v2.0/src/*.sql")),digest,text=True).decode().replace("\r\n","\n")
    clean=re.sub(r"--[^\n]*"," ",re.sub(r"/\*.*?\*/"," ",raw,flags=re.S))
    def captured(pattern):
        found=re.findall(pattern,clean,re.S)
        req(len(found)==1,"Expected unique original Module 1 gate: "+pattern)
        return found[0].strip()
    draws=[captured(r"([^\n]+ AS u"+str(i)+r")(?:,|\n)") for i in (10,11,15)]
    util=captured(r"AS debt_to_income_ratio,\s*(round\(.*?AS utilization_rate),")
    dq=captured(r"behavior_flags AS \(\s*SELECT\s*b.\*,\s*(CASE.*?AS delinquency_count_12m),")
    major=captured(r"AS delinquency_count_12m,\s*(CASE.*?AS major_derogatory_flag)\s+FROM")
    bankruptcy=captured(r"bankruptcy_and_context AS \(\s*SELECT\s*f.\*,\s*(CASE.*?AS bankruptcy_flag),")
    mn=re.search(r"([0-9.]+),\s*-- min_utilization:",raw).group(1)
    mx=re.search(r"([0-9.]+),\s*-- max_utilization:",raw).group(1)
    return ("CREATE TEMP TABLE tmp_m2_stage_1_source_applications AS WITH seeded AS (SELECT raw.*, "
            "'APP-'||lpad(app::text,8,'0') AS application_id,'BASE_POPULATION_V1'::text AS population_id, "
            +mn+"::numeric AS min_utilization,"+mx+"::numeric AS max_utilization FROM audit_inputs raw), "
            +"draws AS (SELECT s.*,"+",".join(draws)+" FROM seeded s), flags AS (SELECT draws.*,"
            +",".join([util,dq,major])+" FROM draws) SELECT flags.*,"+bankruptcy+" FROM flags;")

def import_table(dirpath,name,records):
    cols=list(records[0]); path=dirpath/(name+".csv")
    with path.open("w",newline="") as f:
        writer=csv.DictWriter(f,fieldnames=cols);writer.writerows(records)
    def ty(k):
        v=records[0][k]
        if k in TYPES:return TYPES[k]
        if k in GATES:return "numeric"
        if isinstance(v,bool):return "boolean"
        return "text" if isinstance(v,str) else "numeric"
    types=",".join(k+" "+ty(k) for k in cols)
    return f"CREATE TEMP TABLE {name} ({types}); COPY {name} FROM '{path}' WITH(FORMAT csv);"

def make_tables(cds,model,chosen,work):
    src=next(cds.glob("Module_2*/v1.0/outputs/*_OUTPUT_strategy_run_parameter_snapshot.csv"))
    import io
    settings={}
    for r in csv.DictReader(io.StringIO(checked(src,PARAM_SHA,text=True).decode("utf-8-sig"))):
        settings[r["module2_run_id"]]=(json.loads(r["strategy_params_jsonb"],parse_float=Decimal),
                                  {p["product_type"]:p for p in json.loads(r["product_policy_params_jsonb"],parse_float=Decimal)})
    sources=[];globals_=[];products=[]
    names=model["setting_family_columns"]
    for gid,group in model["groups"].items():
        before,after=[settings[group[s]] for s in ("baseline","challenger")]
        fam=group["tested_policy_families"]
        # A publication label cannot invent a changed input family or omit a listed family's actual difference.
        changed={f for f,keys in names.items() if any(before[0].get(k)!=after[0].get(k) or any(before[1][p].get(k)!=after[1][p].get(k) for p in before[1]) for k in keys)}
        req(set(fam)==changed,gid+" changed-family contract")
        for mask in range(1<<len(fam)):
            key=gid+"_"+str(mask)
            selected={k for bit,f in enumerate(fam) if mask&(1<<bit) for k in names[f]}
            def mix(a,b):return {k:b[k] if k in selected else v for k,v in a.items()}
            global_row=mix(before[0],after[0]);globals_.append(dict(test_key=key,**global_row))
            for product in before[1]:
                products.append(dict(test_key=key,**mix(before[1][product],after[1][product])))
            for (g,app),r in chosen.items():
                if g!=gid:continue
                profile=r["profile"]
                sources.append(dict(gid=gid,app=app,mask=mask,test_key=key,**{MAP[k]:v for k,v in profile.items()}))
    return ([import_table(work,n,rs) for n,rs in (("audit_inputs",sources),("tmp_module2_strategy_params",globals_),("tmp_module2_product_policy_params",products))],len(sources))

def minsets(endpoints,labels,decision_only=False):
    target=endpoints[-1][:1] if decision_only else endpoints[-1]
    masks=[]
    for mask,r in enumerate(endpoints):
        if (r[:1] if decision_only else r)==target and not any(mask & x==x for x in masks):masks.append(mask)
    return sorted(tuple(sorted(f for bit,f in enumerate(labels) if mask&(1<<bit))) for mask in masks)

def declared(rule,group,decision_only):
    key="decision_only_minimal_setting_sets" if decision_only else "minimal_setting_sets"
    if key in rule:
        return sorted(tuple(sorted(b)) for b in rule[key])
    detail=rule["detail"]
    if decision_only and "For the decision label alone" in detail:
        text=detail.split("alternatives: ")[-1].split(". The exact")[0]
    else:text=detail.split("Starting with the baseline settings, ")[1].split(" reproduced the challenger")[0]
    return sorted(tuple(sorted(f for f in group["tested_policy_families"] if f in term)) for term in text.split(" or "))

def evaluate(model,chosen,results):
    outcomes=defaultdict(dict);witness=defaultdict(dict)
    with results.open() as f:
        for g,app,mask,decision,path,resolution,amount,native_witness in csv.reader(f):
            witness[g,int(app)][int(mask)]=json.loads(native_witness)
            outcomes[g,int(app)][int(mask)]=(decision,path,resolution,Decimal(amount) if amount else None)
    truths={};kinds=Counter(); evidence=Counter(); native_portfolio=defaultdict(set)
    for (g,app),sample in chosen.items():
        stored=sample["endpoints"]; group=model["groups"][g]; row=group["rules"][sample["code"]]
        ordered=[outcomes[g,app][mask] for mask in range(1<<len(group["tested_policy_families"]))]
        req([ordered[0],ordered[-1]]==stored,f"Native endpoint differs: {g}/{app} {ordered[0]} {ordered[-1]} vs {stored}")
        if ordered[0]==ordered[-1]:
            req(row["support"]!="policy-substitution",f"Unchanged endpoint assigned substitution: {g}/{app}")
            wa,wb=observed_witnesses(row)
            req(wa in witness[g,app][0] and wb in witness[g,app][len(ordered)-1],f"Unsupported native witness: {g}/{app} {row['label']}")
            kinds["stable"]+=1;continue
        kind="decision" if stored[0][0]!=stored[1][0] else "route" if stored[0][1:3]!=stored[1][1:3] else "amount"
        kinds[kind]+=1
        exact=minsets(ordered,group["tested_policy_families"]); decision=minsets(ordered,group["tested_policy_families"],True)
        req(exact==declared(row,group,False),f"Native exact minimal subsets {g}/{app}: {exact} vs {row}")
        req(all(exact==s for s in reader_sets(row,group,False)),f"Incorrect exact mechanism in reader text {g}/{app}")
        if kind=="decision":
            req(decision==declared(row,group,True) and all(decision==s for s in reader_sets(row,group,True)),
                f"Native decision subsets {g}/{app}: {decision} vs {row}")
        if g=="CG02" and tuple(r[0] for r in stored)==("COUNTEROFFER","APPROVE"):evidence["opening_cohort"]+=1
        if g=="CG20" and app==1:
            def native(names):
                mask=sum(1<<group["tested_policy_families"].index(s) for s in names);res=ordered[mask];return res[0],res[-1]
            expanded=["expanded counteroffer eligibility"]
            req(native(expanded)==("COUNTEROFFER",20000) and native(expanded+["product amount limit"])==("MANUAL_REVIEW",None) and
                native(expanded+["product amount limit","counteroffer sizing rules"])==("COUNTEROFFER",17500),"CG20 three-setting reversal")
            evidence["cg20_control"]=1
        truths[g,app]=(exact,decision)
        native_portfolio[g].add(sample["code"])
        evidence["alternative"]+=int(len(exact)>1);evidence["joint"]+=int(any(len(c)>1 for c in exact))
    swap=None
    for ((g,x),s1),((h,y),s2) in itertools.combinations(chosen.items(),2):
        if g!="CG02" or g!=h or (g,x) not in truths or (h,y) not in truths:continue
        if tuple(z[0] for z in s1["endpoints"])!=tuple(z[0] for z in s2["endpoints"]):continue
        A,B=truths[g,x][0],truths[h,y][0]
        if A==B:continue
        codes=bytearray(base64.b64decode(model["groups"][g]["app_codes"]))
        before=Counter(struct.iter_unpack("<H",codes))
        ix=2*(x-1);iy=2*(y-1);codes[ix:ix+2],codes[iy:iy+2]=codes[iy:iy+2],codes[ix:ix+2]
        req(Counter(struct.iter_unpack("<H",codes))==before,"Swap changed the count")
        reported=[model["groups"][g]["rules"][struct.unpack_from("<H",codes,2*(n-1))[0]] for n in (x,y)]
        req(A!=declared(reported[0],model["groups"][g],False) and B!=declared(reported[1],model["groups"][g],False),"Swap was not detected")
        swap={"group":g,"applications":[f"APP-{i:08d}" for i in (x,y)],"decision_pair":[e[0] for e in s1["endpoints"]],"preserved_cell_and_portfolio_counts":True,"rejected_both_false_assignments":True};break
    req(swap and len(native_portfolio)==20 and evidence["opening_cohort"]==1410 and evidence["cg20_control"]==1,"Missing independent strata")
    return {"complete_cg02_counteroffer_to_approve_cohort":evidence["opening_cohort"], "cg20_three_setting_control_verified":True, "reader_facing_rule_text_and_structured_sets_checked":True, "stable_witnesses_checked_against_native_predicates":kinds["stable"]*2, "stratified_applications":len(chosen),"strata_by_observed_change":dict(kinds),"group_rule_patterns_checked":sum(map(len,native_portfolio.values())),
            "joint_sufficient_sample_cases":evidence["joint"],"alternative_sufficient_sample_cases":evidence["alternative"],"native_endpoint_or_attribution_disagreements":0,"same_cell_negative_control":swap}

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("cds",type=Path);p.add_argument("--kit",type=Path,default=Path("."));p.add_argument("--pg-bin",type=Path,required=True);args=p.parse_args()
    model=json.loads((args.kit/"reproduction/all_policy_drivers.json").read_text())
    with tempfile.TemporaryDirectory(prefix="recon-native-rule-") as name:
        work=Path(name);chosen,strata=input_sample(args.cds,model);stages=sql_stages(args.cds)
        inputs,n=make_tables(args.cds,model,chosen,work)
        results=work/"source-results.csv"
        commands=["SET jit=off;"]+inputs+[native_gates(args.cds)]+stages+[f"COPY (SELECT gid,app,mask,decision_outcome,decision_path,decision_resolution_source,approved_amount,{witness_sql()} FROM tmp_m2_stage_6_final_decision_resolution) TO '{results}' CSV;"]
        subprocess.run([str(args.pg_bin/"initdb"),"-D",str(work/"db"),"-A","trust","--no-locale"],capture_output=True,text=True,check=True)
        process=subprocess.run([str(args.pg_bin/"postgres"),"--single","-D",str(work/"db"),"postgres"],input=" ".join(" ".join(q.splitlines()) for q in commands)+"\n",capture_output=True,text=True)
        if process.returncode or not results.exists():
            errors=[line for line in process.stderr.splitlines() if "ERROR" in line or "HINT" in line];raise ValueError("PostgreSQL rejected stage: "+" ".join(errors)[:900])
        receipt=evaluate(model,chosen,results)
        receipt.update(postgresql=subprocess.check_output([str(args.pg_bin/"postgres"),"--version"],text=True).strip(),
                        original_module2_sql_sha256=SQL_HASH,source_stages=[2,3,4,5,6],registered_pairs=20,
                        distinct_group_changed_route_pairs_sampled=len(strata),application_policy_substitutions_executed=n,
                        source_gates="Pinned native Module 1 PostgreSQL draw and gate expressions on original archived score band and population/application seed",
                        scope="Native SQL expressions tested on one sample of every published explanation class and every observed changed routing-path pair within each group. Same-cell permutation checks account assignment independently from aggregate counts.")
        output=json.dumps(receipt,indent=2)+"\n";(args.kit/"reproduction/audit/native_policy_label_validation.json").write_text(output);print(output,end="")

if __name__=="__main__":main()
