"""Check identity of every stored selection in the application filter against a raw-source recount."""
import argparse
import base64
import hashlib
import json
from pathlib import Path

def check(saved, oracle):
    def ids(gate):
        bits=base64.b64decode(gate["bits"],validate=True)
        if len(bits)!=6250: raise ValueError("Unexpected bitmap size")
        return {n for n in range(1,50001) if bits[(n-1)//8] & (1<<(n-1)%8)}
    def identity(selected,expected):
        h=hashlib.sha256()
        for n in sorted(selected): h.update(f"APP-{n:08d}\n".encode("ascii"))
        if len(selected)!=expected["count"] or h.hexdigest()!=expected["sorted_ids_sha256"]:
            raise ValueError("Filter includes different applications than the independent source recount.")
    result={}
    for name, section, expected in (("policy_band",saved,oracle["runs"]),("just_cleared",saved["cleared_approval"],oracle["near_approvals_by_run"])):
        unions={}
        checked=0
        for run,row in section["runs"].items():
            union=set()
            for gate in row["gates"]:
                selected=ids(gate)
                identity(selected,expected[run][gate["parameter"]])
                if len(selected)!=gate["count"]: raise ValueError("Wrong stored gate count")
                union.update(selected)
                checked+=1
            identity(union,expected[run]["any"])
            if len(union)!=row["any_count"]: raise ValueError("Wrong stored run count")
            unions[run]=union
        combined={}
        for group,row in section["comparisons"].items():
            left,right=oracle["pairs"][group]
            a,b=unions[left],unions[right]
            observed=(len(a),len(b),len(a & b),len(a | b))
            if observed!=tuple(row[k] for k in ("baseline_count","challenger_count","both_count","either_count")):
                raise ValueError(f"Incorrect paired application count {group}")
            if name=="policy_band":
                orig=oracle["union_by_pair"][group]
                identity(a | b,{"count":orig["either_count"],"sorted_ids_sha256":orig["sorted_either_ids_sha256"]})
            combined[group]=len(a|b)
        result[name]={"gate_bitmaps_checked":checked,"runs":len(unions),"pairs":len(combined),
                      "sum_within_pair_distinct_applications":sum(combined.values()),"CG02":combined["CG02"]}
    result["result"]="pass"
    return result

if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("browser_membership",type=Path)
    parser.add_argument("raw_source_receipt",type=Path)
    args=parser.parse_args()
    print(json.dumps(check(json.loads(args.browser_membership.read_bytes()),json.loads(args.raw_source_receipt.read_bytes())),indent=2))
