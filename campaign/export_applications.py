"""Export wide baseline/challenger comparisons from the verified CDS campaign archive.

Examples:
  python export_applications.py CDS --group CG02 --application APP-00037759 --output case.csv
  python export_applications.py CDS --group CG02 --changed-only --output changes.csv
  python export_applications.py CDS --group CG02 --with-policy-explanation --output cg02-policy.csv
  python export_applications.py CDS --all-pairs --output all-pairs.csv

Each output row is one application within one named registered comparison. The ten
outcome columns each have baseline/challenger values. Null is blank; zero stays zero.
The changed-only filter retains a row when any of those ten outputs differs. Numbers
are archive values before display rounding. Ordering is by application then group.
One selected ID reads its addressed, authenticated shard. A full run checks all 500.
"""
import argparse
import base64
import csv
import json
import struct
import os
from pathlib import Path
import re
import tempfile

from replay_campaign import FIELDS, OFFER, observations, read_inputs, require, setup_group

CONTEXT = ["comparison_group_id", "module1_run_id", "module1_scenario_set_name", "module1_scenario_name",
           "population_id", "application_id", "baseline_module2_run_id", "challenger_module2_run_id",
           "baseline_strategy", "challenger_strategy", "baseline_observed_utc", "challenger_observed_utc"]
FLAGS = ["decision_changed", "any_output_changed", "baseline_offer", "challenger_offer",
         "offer_membership_changed", "offer_movement", "changed_field_count", "changed_fields"]
HEADERS = CONTEXT + FLAGS + [f"{side}_{name}" for name in FIELDS.values() for side in ("baseline", "challenger")]


POLICY_COLUMNS = ['policy_rule', 'policy_explanation', 'policy_replay_scope']

def load_rule_index(groups, applicants):
    path=Path(__file__).resolve().parent/'reproduction'/'all_policy_drivers.json'
    proof=json.loads(path.read_text(encoding='utf-8'))['groups']
    residual=json.loads((path.parent/'residual_policy.json').read_text(encoding='utf-8'))
    annotations=[]
    for trace in residual['traces']:
        slots=lambda key: [residual['reason_codes'][i] for i in trace[key]][:3]
        minimal=[[name for bit,name in enumerate(residual['policy_family_bits']) if mask & (1<<bit)]
                 for mask in trace['sufficient_family_masks']]
        annotation=(f" Displayed reasons changed from {', '.join(slots('baseline_eligible')) or 'none'} "
                    f"to {', '.join(slots('challenger_eligible')) or 'none'}. "
                    f"Minimal setting combinations reproducing the route, amount and three reason slots: "
                    + ' OR '.join(' + '.join(family) for family in minimal) + '.')
        annotations.append(annotation)
    result={}
    for gid in groups:
        part=proof[gid]
        codes=base64.b64decode(part['app_codes'],validate=True)
        require(len(codes)==2*applicants and part['portfolio']['count']==applicants,
                f'Policy index does not cover the source population for {gid}')
        rules=[(r['label'],r['detail'],r['scope']) for r in part['rules']]
        require(all(all(isinstance(v,str) and v.strip() for v in rec) for rec in rules),
                f'Incomplete policy explanations for {gid}')
        require(all(n[0]<len(rules) for n in struct.iter_unpack('<H',codes)),
                f'Unrecognized policy rule assignment for {gid}')
        result[gid]=(codes,rules, {seq:annotations[trace] for seq,trace in residual['groups'][gid]['records']})
    return result


def export(repo, group_id, app_id, changed_only, stream, *, with_policy=False):
    archive, manifest, tables, _ = read_inputs(repo)
    ids = [group_id] if group_id is not None else sorted(manifest["groups"])
    require(all(group in manifest["groups"] for group in ids), "Choose a registered CG01–CG20 comparison.")
    selected_id = None
    if app_id is not None:
        require(re.fullmatch(r"APP-[0-9]{8}", app_id), "Use the full eight-digit application ID, for example APP-00037759.")
        selected_id = int(app_id[4:])
        require(1 <= selected_id <= manifest["applications"], "Application ID falls outside this campaign.")

    specs = []
    for group in ids:
        config = setup_group(group, manifest, tables)
        left, right = manifest["groups"][group]
        baseline, challenger = config["baseline_run"],config["challenger_run"]
        provenance = [baseline, challenger, config["baseline_strategy"], config["challenger_strategy"],
                      manifest["executionProvenance"][baseline]["observedUTC"],
                      manifest["executionProvenance"][challenger]["observedUTC"]]
        scope = [group, config["source_run"], config["scenario_set"], config["scenario"], config["population_id"]]
        specs.append((left, right, scope, provenance))

    writer = csv.writer(stream, lineterminator="\n")
    driver_index=load_rule_index(ids,manifest['applications']) if with_policy else {}
    extra_columns=([*('source_'+name for name in manifest['sourceFields']),*POLICY_COLUMNS]
                   if with_policy else [])
    writer.writerow(HEADERS+extra_columns)
    scanned = written = 0
    for row in observations(archive, manifest, selected_id, include_source=with_policy):
        application, by_run = row[:2]
        for left_idx, right_idx, scope, provenance in specs:
            scanned += 1
            left, right = by_run[left_idx], by_run[right_idx]
            changed = [name for name,lval,rval in zip(FIELDS.values(),left,right) if lval != rval]
            if changed_only and not changed:
                continue
            baseline_offer, challenger_offer = left[0] in OFFER, right[0] in OFFER
            movement = {(False,False):"NO_OFFER_EITHER", (True,True):"OFFER_BOTH",
                        (False,True):"GAINED", (True,False):"LOST"}[baseline_offer,challenger_offer]
            flags = [int(left[0]!=right[0]), int(bool(changed)), int(baseline_offer), int(challenger_offer),
                     int(baseline_offer!=challenger_offer), movement, len(changed), "|".join(changed)]
            values = [v for pair in zip(left,right) for v in pair]
            extra=[]
            if with_policy:
                source=row[2][manifest['runSource'][left_idx]]
                codes,rules,residual=driver_index[scope[0]]
                sequence=int(application[4:])
                code=struct.unpack_from('<H',codes,2*(sequence-1))[0]
                label,detail,scope_note=rules[code]
                extra=[*source,label,detail+residual.get(sequence,''),scope_note]
            writer.writerow([*scope, application, *provenance, *flags, *values,*extra])
            written += 1
    expected = len(specs)*(1 if selected_id is not None else manifest["applications"])
    require(scanned == expected, f"Expected {expected:,} paired application rows, saw {scanned:,}.")
    return scanned, written


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("cds_checkout",type=Path)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--group", help="Registered strategy comparison, such as CG02.")
    mode.add_argument("--all-pairs",action="store_true", help="Export each registered pair; one million rows without filters.")
    parser.add_argument("--application", help="Optional synthetic application ID, from APP-00000001 through APP-00050000.")
    parser.add_argument("--with-policy-explanation", action="store_true", help="Append the shared source measurements and the indexed policy-replay label, explanation and scope for each application.")
    parser.add_argument("--changed-only", action="store_true", help="Only emit rows with at least one of the ten output fields changed.")
    parser.add_argument("--output", type=Path, required=True, help="Destination CSV outside the source checkout. Atomic replacement on success.")
    args = parser.parse_args()
    repo, target = args.cds_checkout.resolve(), args.output.resolve()
    if target.is_relative_to(repo) or target.suffix.lower() != ".csv":
        parser.error("Choose a .csv file outside the input repository.")
    target.parent.mkdir(parents=True, exist_ok=True)
    scratch = None
    try:
        with tempfile.NamedTemporaryFile("w", newline="", encoding="utf-8", dir=target.parent, delete=False) as f:
            scratch = Path(f.name)
            scanned, written = export(repo,args.group,args.application,args.changed_only,f,with_policy=args.with_policy_explanation)
        os.replace(scratch,target)
    except (ValueError,OSError) as e:
        parser.exit(2,f"Export rejected: {e}\n")
    finally:
        if scratch:
            scratch.unlink(missing_ok=True)
    print(f"Checked {scanned:,} paired application rows; exported {written:,} to {target}.")


if __name__ == "__main__":
    main()
