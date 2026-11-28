"""Compare CG16 and CG17 intervention effects application by application in the original all-pairs export.

python reproduction/audit/verify_guardrail_ids.py ../campaign-results/all-pairs.csv --output ../campaign-results/guardrail_id_comparison.json
"""
import argparse
from collections import Counter
import csv
from decimal import Decimal
import hashlib
import json
from pathlib import Path

GROUPS = ("CG16", "CG17")
SOURCES = {"CG16":"M1-18", "CG17":"M1-19"}
NUMERIC = {"approved_amount", "approved_expected_loss_amount", "approved_monthly_payment_proxy", "approved_payment_to_income_ratio"}
FIELDS = ("decision_outcome", "approved_amount", "approved_expected_loss_amount", "approved_monthly_payment_proxy",
          "approved_payment_to_income_ratio", "primary_reason_code", "secondary_reason_code",
          "tertiary_reason_code", "decision_path", "decision_resolution_source")
OFFERS = {"APPROVE", "COUNTEROFFER"}
LEDGER = "21052a6deff0027672cc140a30ceb39fd3b2a22c9ac5ce45b38fca80be477f60"


def check(source):
    digest = hashlib.sha256()
    with source.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024*1024), b""):
            digest.update(chunk)
    if digest.hexdigest() != LEDGER:
        raise ValueError("The wide export differs from the pinned study")
    keyed = {group:{} for group in GROUPS}
    with source.open(encoding="utf-8-sig", newline="") as stream:
        rows=csv.reader(stream)
        header=next(rows)
        group_pos=header.index("comparison_group_id")
        id_pos=header.index("application_id")
        source_pos=header.index("module1_run_id")
        field_pos=[(header.index("baseline_"+f),header.index("challenger_"+f)) for f in FIELDS]
        for row in rows:
            group=row[group_pos]
            if group not in keyed:
                continue
            app=row[id_pos]
            if row[source_pos] != SOURCES[group] or app in keyed[group]:
                raise ValueError(f"Unexpected source or duplicate application in {group}: {app}")
            decision = tuple(row[ix] for ix in field_pos[0])
            offers = tuple(v in OFFERS for v in decision)
            principal = tuple(Decimal(row[ix]) if offers[i] else Decimal(0) for i,ix in enumerate(field_pos[1]))
            changed=[]
            for field,(left,right) in zip(FIELDS,field_pos):
                a,b=row[left],row[right]
                if a!=b and (field not in NUMERIC or not a or not b or Decimal(a)!=Decimal(b)):
                    changed.append(field)
            transition = list(decision) if decision[0]!=decision[1] else []
            effect=(int(offers[1])-int(offers[0]), int((principal[1]-principal[0])*100), transition, changed)
            keyed[group][app]=(decision,offers,effect)
    if keyed["CG16"].keys() != keyed["CG17"].keys() or len(keyed["CG16"]) != 50000:
        raise ValueError("The controls require 50,000 identical application IDs")
    counts=Counter()
    fingerprints = {group:hashlib.sha256() for group in GROUPS}
    for app in sorted(keyed["CG16"]):
        old,new = (keyed[group][app] for group in GROUPS)
        counts["different_starting_decisions"]+=old[0][0]!=new[0][0]
        counts["different_starting_offer_membership"]+=old[1][0]!=new[1][0]
        counts["different_ending_decisions"]+=old[0][1]!=new[0][1]
        counts["different_ending_offer_membership"]+=old[1][1]!=new[1][1]
        for metric,a,b in zip(("direction_of_offer_change","offered_principal_delta","changed_decision_transition","changed_business_fields"),old[2],new[2]):
            counts["different_"+metric]+=a!=b
        for group,record in zip(GROUPS,(old,new)):
            encoded=json.dumps([app,*record[2]],separators=(",",":")).encode("utf-8")
            fingerprints[group].update(encoded+b"\n")
    hashes = {group:d.hexdigest() for group,d in fingerprints.items()}
    if hashes["CG16"] != hashes["CG17"] or counts["different_starting_decisions"]!=1290 or counts["different_starting_offer_membership"]!=1281:
        raise ValueError(f"Paired control failed: {dict(counts)}")
    return {"source_sha256":LEDGER,"source_runs":SOURCES,"paired_application_ids":len(keyed["CG16"]),
            "per_id_checks":dict(counts),"effect_vector_sha256":hashes,
            "fingerprint_columns":["application_id","change_in_offer_membership","change_in_offered_principal_cents",
                                   "ordered_decision_pair_for_a_changed_decision_or_empty","changed_fields_in_source_order"],
            "scope":"These effects were compared across the two guardrail scenarios. Equality of the changed-field set does not assert equality of every field's old and new values across source scenarios."}


if __name__ == "__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source",type=Path)
    parser.add_argument("--output",type=Path,required=True)
    args=parser.parse_args()
    if args.source.resolve()==args.output.resolve():
        parser.error("Choose an output separate from the source")
    result=check(args.source)
    args.output.write_text(json.dumps(result,indent=2)+"\n",encoding="utf-8")
    print(json.dumps(result["per_id_checks"],indent=2))
