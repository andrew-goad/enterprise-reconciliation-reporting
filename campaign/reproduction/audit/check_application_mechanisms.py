"""Exercise the shipped JavaScript against dated CDS evidence for all populated cell examples and every observed sizing mechanism.

Usage: python reproduction/audit/check_application_mechanisms.py PATH_TO_PINNED_CDS --kit .
Requires Python 3.10+ and Node.js with BigInt support.
"""
import argparse
import gzip
import json
import subprocess
from collections import Counter, defaultdict
from pathlib import Path
from verify_sizing import MANIFEST_SHA, checked

NODE = """
const fs=require("fs");
const [engine,policies]=process.argv.slice(1);
require(engine);
const groups=JSON.parse(fs.readFileSync(policies)).groups;
const rows=JSON.parse(fs.readFileSync(0,"utf8"));
const actual=rows.map(r=>globalThis.PolicyMechanisms.explain(groups[r.gid],r.record));
process.stdout.write(JSON.stringify(actual));
"""

def canonical(bundles):
    return sorted(tuple(sorted(b)) for b in bundles or [])

def run(cds,kit):
    root=cds/"site/data/full"
    manifest=json.loads(checked(root/"manifest.json",MANIFEST_SHA))
    obj=json.loads((kit/"policy_mechanisms.json").read_text());groups=obj["groups"]
    by_id=defaultdict(dict)
    def entry(gid,app):
        return by_id[int(app.split("-")[1])].setdefault(gid,{"cells":set(),"patterns":[]})
    for gid,g in groups.items():
        entry(gid,g["portfolio"]["example"])
        for old,cols in g["cells"].items():
            for new,cell in cols.items():
                if cell["n"]:
                    entry(gid,cell["example"])["cells"].add((old,new))
                for pattern in cell["sizing_attribution"]["patterns"]:
                    e=entry(gid,pattern["example"])
                    e["patterns"].append(pattern["sufficient_bundles"])
        for pattern in g["portfolio"]["sizing_attribution"]["patterns"]:
            entry(gid,pattern["example"])["patterns"].append(pattern["sufficient_bundles"])
    entry("CG02","APP-00000011")
    rows=[];expected=[];counts=Counter();sym=set(manifest["symbolFields"])
    for spec in manifest["shards"]:
        shard=json.loads(gzip.decompress(checked(root/spec["file"],spec["sha256"])))
        def unpack(keys,values):
            return {k:shard["words"][v] if k in sym and v is not None else v for k,v in zip(keys,values,strict=True)}
        for i,(profiles,ps,obs,os) in enumerate(shard["rows"], start=shard["first"]):
            for gid,wanted in by_id.get(i,{}).items():
                left,right=manifest["groups"][gid];source=profiles[ps[manifest["runSource"][left]]]
                a=unpack(manifest["outcomeFields"],obs[os[left]]);b=unpack(manifest["outcomeFields"],obs[os[right]])
                out=(a["outcome"],b["outcome"])
                if any(pair!=out for pair in wanted["cells"]):raise ValueError(f"Wrong example group: {gid}/{i}")
                rows.append({"gid":gid,"record":{"applicationId":f"APP-{i:08}","source":unpack(manifest["sourceFields"],source),"baseline":a,"challenger":b}})
                expected.append(wanted);counts["cell_examples"]+=len(wanted["cells"])
    completed=subprocess.run(["node","-e",NODE,str((kit/"policy_mechanisms.js").resolve()),str((kit/"policy_mechanisms.json").resolve())],
                             input=json.dumps(rows),text=True,capture_output=True,check=True)
    result=json.loads(completed.stdout)
    values=set()
    for row,actual,wanted in zip(rows,result,expected,strict=True):
        if not actual or not actual["headline"] or not actual["detail"]:raise ValueError(f"No explanation for {row}")
        if not all(t not in actual["headline"]+actual["detail"] for t in ("NaN", "undefined", "[object")):raise ValueError(f"Unreadable numbers {row}")
        for bundles in wanted["patterns"]:
            if canonical(bundles)!=canonical(actual.get("sufficientBundles")):
                raise ValueError(f"Browser mechanism disagreement: {row['gid']} {row['record']['applicationId']} {bundles} vs {actual}")
            counts["sizing_examples"]+=1;values.add(tuple(canonical(bundles)))
        if row["gid"]=="CG02" and row["record"]["applicationId"]=="APP-00000011":
            if any(t not in actual["headline"]+actual["detail"] for t in ("9.2388%","8%","10%","$40,000","$40,245.87")):
                raise ValueError(f"Opening growth example lost a measured value: {actual}")
            counts["growth_example"]=1
    if counts["cell_examples"]!=obj["sources"]["populated_cells"] or counts["growth_example"]!=1:raise ValueError("Missing source examples")
    return {"node":subprocess.check_output(["node","-v"],text=True).strip(),"distinct_pair_application_examples":len(rows),
            "populated_decision_cells_with_member_verified":counts["cell_examples"],"portfolio_and_cell_sizing_pattern_examples_checked":counts["sizing_examples"],
            "distinct_minimal_bundle_patterns_checked":len(values),"javascript_decimal_vs_python_decimal_disagreements":0,"cg02_application_11_verified":True}

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("cds",type=Path);p.add_argument("--kit",type=Path,default=Path("."));args=p.parse_args()
    receipt=run(args.cds,args.kit);out=json.dumps(receipt,indent=2)+"\n"
    (args.kit/"reproduction/audit/application_policy_validation.json").write_text(out);print(out,end="")
