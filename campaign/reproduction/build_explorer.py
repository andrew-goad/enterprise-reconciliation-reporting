"""Build the offline enterprise reconciliation campaign and audit narratives.

python reproduction/build_explorer.py --cds PATH_TO_CDS --build PATH_TO_KIT
"""
import argparse
import base64
from functools import lru_cache
import gzip
from hashlib import sha256
import json
from struct import iter_unpack

from opening_case import opening_case, opening_html
from pathlib import Path

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--cds", required=True, type=Path)
parser.add_argument("--build", required=True, type=Path)
args = parser.parse_args()
build = args.build
source = args.cds / "site" / "data" / "full"
def read(path):
    return json.loads(path.read_text(encoding="utf-8"))

summary = read(build / "campaign.json")
narratives = read(build / "narratives.json")
audit = read(build / "audit_stories.json")
decision_groups = read(build / "decision_groups.json")
mechanisms = read(build / "policy_mechanisms.json")
growth = read(build / "reproduction" / "cg02_drivers.json")
drivers = read(build / "reproduction" / "all_policy_drivers.json")
residual = read(build / "reproduction" / "residual_policy.json")
if set(drivers["groups"]) != set(decision_groups):
    raise ValueError("Per-application policy evidence must cover all campaign comparisons.")
growth_cell = decision_groups["CG02"]["COUNTEROFFER"]["APPROVE"]
if (growth["full_approval_discrepancies"] or growth["counteroffer_to_approve"] != growth_cell["count"]
        or sum(sum(c.values()) for c in growth["minimal_changes_for_approval_by_reason"].values()) != growth_cell["count"]):
    raise ValueError("The growth-policy replay differs from the recorded full approvals for CG02.")
explainer = (build / "policy_mechanisms.js").read_text(encoding="utf-8")
if "</script" in explainer.lower():
    raise ValueError("The policy explanation code cannot be embedded as a standalone script.")
if set(mechanisms["groups"]) != set(decision_groups):
    raise ValueError("Policy evidence must cover the same comparisons as the decision matrix.")
phrases = read(build / "reason_phrases.json")
rule = read(build / "cg06_rule_check.json")
sizing = read(build / "cg18_rule_check.json")
control_test = read(build / "reproduction" / "audit" / "cg06_controls.json")["swap"]
traces = read(build / "cg06_application_traces.json")
mask=base64.b64decode(rule["expected_change_mask"]["payload"],validate=True)
targets={f"APP-{i+1:08d}" for i in range(rule["counts"]["applications"]) if mask[i//8] & (1<<(i%8))}
if set(traces)!=targets or len(targets)!=rule["counts"]["expected_change"]:
    raise ValueError("Application traces differ from the independently predicted routing population.")
compact_traces={}
for app_id,x in traces.items():
    if (x["expected_baseline"], x["expected_challenger"])!=("MANUAL_REVIEW","DECLINE") or len(x["binding_limit"])!=1 or len(x["failed_tests"])!=1:
        raise ValueError(f"Ambiguous or unsupported application trace: {app_id}")
    compact_traces[app_id]=[x["request"],x["rounded_ceiling"],x["minimum_viable"],x["binding_limit"][0],x["failed_tests"][0]]
manifest = read(source / "manifest.json")
symbols = set(manifest["symbolFields"])

@lru_cache(maxsize=20)
def load_shard(filename, expected):
    data = (source / filename).read_bytes()
    if sha256(data).hexdigest() != expected:
        raise ValueError(f"Shard digest disagrees: {filename}")
    return json.loads(gzip.decompress(data))

def application(group_id, app_id):
    seq = int(app_id.split("-")[1])
    meta = next(x for x in manifest["shards"] if x["first"] <= seq <= x["last"])
    shard = load_shard(meta["file"], meta["sha256"])
    sources, source_refs, decisions, decision_refs = shard["rows"][seq - shard["first"]]
    a, b = manifest["groups"][group_id]
    def decode(names, values):
        return {k: shard["words"][v] if k in symbols and v is not None else v
                for k, v in zip(names, values, strict=True)}
    if manifest["runSource"][a] != manifest["runSource"][b]:
        raise ValueError(f"Unmatched population in {group_id}")
    left = decode(manifest["outcomeFields"], decisions[decision_refs[a]])
    right = decode(manifest["outcomeFields"], decisions[decision_refs[b]])
    source_index = manifest["runSource"][a]
    base_run, challenger_run = manifest["runs"][a], manifest["runs"][b]
    return {
        "applicationId": app_id, "group": group_id,
        "baseline": left, "challenger": right,
        "source": decode(manifest["sourceFields"], sources[source_refs[source_index]]),
        "baseRun": base_run, "challengerRun": challenger_run, "sourceRun": manifest["sources"][source_index],
        "baselineProvenance": manifest["executionProvenance"][base_run],
        "challengerProvenance": manifest["executionProvenance"][challenger_run],
        "changedFields": [k for k in manifest["outcomeFields"] if left[k] != right[k]],
    }

cases = {}
if set(audit) != set(narratives) or set(audit) != {g["id"] for g in summary["groups"]} or len(audit) != 20:
    raise ValueError("The portfolios, historical narratives and recorded audit evidence must cover all 20 pairs.")
for g in summary["groups"]:
    gid = g["id"]
    driver, control = audit[gid]["driver"], audit[gid]["unchanged"]
    sample_ids = {narratives[gid]["example"]["id"], driver["app_id"], control["app_id"]}
    if control.get("amount_app_id"):
        sample_ids.add(control["amount_app_id"])
    if gid=="CG02":
        sample_ids.update(growth["examples"])
        sample_ids.add("APP-00000636")
    if gid=="CG06":
        sample_ids.update(control_test["ids"])
    if gid=="CG18":
        sample_ids.add(sizing["CG18"]["featured"]["application"])
    for slice_ in [residual["groups"][gid], *residual["groups"][gid]["cells"].values()]:
        if sum(pattern["count"] for pattern in slice_["family_patterns"]) != slice_["n"]:
            raise ValueError(f"{gid}: residual reason counts do not reconcile")
        sample_ids.update(pattern["example"] for pattern in slice_["family_patterns"] if pattern.get("example"))
        if slice_.get("example"):
            sample_ids.add(slice_["example"])
    cells = decision_groups[gid]
    policy = mechanisms["groups"][gid]
    driver_group = drivers["groups"][gid]
    app_map = base64.b64decode(driver_group["app_codes"], validate=True)
    rules = driver_group["rules"]
    if len(app_map) != g["matched"] * 2 or any(code >= len(rules) for (code,) in iter_unpack("<H", app_map)):
        raise ValueError(f"{gid}: invalid per-application policy replay index")
    sections = [(driver_group["portfolio"], g["matched"])]
    for before, row in cells.items():
        sections.extend((driver_group["cells"][before][after], cell["count"]) for after, cell in row.items())
    for section, count in sections:
        if section["count"] != count or sum(p["count"] for p in section["patterns"]) != count:
            raise ValueError(f"{gid}: rule pattern totals differ from the portfolio or decision-pair count")
        for pattern in section["patterns"]:
            if example := pattern.get("example"):
                sample_ids.add(example)
                start = (int(example[4:])-1)*2
                code = int.from_bytes(app_map[start:start+2], "little")
                if rules[code]["label"] != pattern["label"]:
                    raise ValueError(f"{gid}/{example}: linked example disagrees with its rule pattern")
    for before, row in cells.items():
        if set(policy["cells"][before]) != set(row):
            raise ValueError(f"{gid}: policy evidence must cover every {before} decision pairing")
    # Keep the worked policy applications available when readers save the HTML alone.
    for evidence in [policy["portfolio"], *(cell for row in policy["cells"].values() for cell in row.values())]:
        for bundle in evidence["sizing_attribution"]["patterns"]:
            if bundle.get("example"):
                sample_ids.add(bundle["example"])
        if evidence.get("example"):
            sample_ids.add(evidence["example"])
    for before, row in g["transitions"].items():
        for after, count in row.items():
            cell = cells[before][after]
            if cell["count"] != count or bool(cell["example_id"]) != bool(count):
                raise ValueError(f"{gid}: {before} to {after} narrative count or example differs")
            if count:
                sample_ids.add(cell["example_id"])
                for pattern in cell["reason_patterns"][:3]:
                    sample_ids.add(pattern["app_id"])
    cases[gid] = {app:application(gid,app) for app in sorted(sample_ids)}
    for before, row in cells.items():
        for after, cell in row.items():
            if not cell["count"]:
                continue
            for p in driver_group["cells"][before][after]["patterns"]:
                if key := p.get("example"):
                    example = cases[gid][key]
                    if (example["baseline"]["outcome"], example["challenger"]["outcome"]) != (before, after):
                        raise ValueError(f"{gid}/{key}: rule example belongs to another decision group")
            representative = cases[gid][cell["example_id"]]
            leading = cell["leading_reason"]
            for side, outcome in (("baseline", before), ("challenger", after)):
                if representative[side]["outcome"] != outcome or representative[side]["primary"] != leading[side]:
                    raise ValueError(f"{gid}: representative record differs from {before} to {after} reason or decision")
            for pattern in cell["reason_patterns"][:3]:
                trace = cases[gid][pattern["app_id"]]
                if ((trace["baseline"]["outcome"], trace["challenger"]["outcome"]) != (before, after)
                        or (trace["baseline"]["primary"], trace["challenger"]["primary"]) != (pattern["baseline"], pattern["challenger"])):
                    raise ValueError(f"{gid}: reason-pattern application does not match its decision group or recorded reasons")
    if gid=="CG02":
        for app_id, tested in growth["examples"].items():
            app = cases[gid][app_id]
            if (app["baseline"]["outcome"] != "COUNTEROFFER" or app["challenger"]["outcome"] != "APPROVE"
                    or app["baseline"]["primary"] != tested["baseline_primary"]
                    or app["source"]["product"] != tested["product"]
                    or float(app["source"]["pd"]) != float(tested["estimated_default_probability"])
                    or float(app["baseline"]["approved"]) != float(tested["baseline_offer"])
                    or float(app["challenger"]["approved"]) != float(tested["growth_offer"])):
                raise ValueError(f"{app_id}: CG02 replay disagrees with the archived application")
    changed = cases[gid][driver["app_id"]]
    for side in ["baseline", "challenger"]:
        if changed[side]["outcome"] != driver[side+"_decision"] or changed[side]["primary"] != driver[side+"_reason"]:
            raise ValueError(f"{gid}: recorded evidence does not support its driver example")
    if control.get("amount_app_id"):
        stable=cases[gid][control["amount_app_id"]]
        if stable["baseline"]["outcome"]!=stable["challenger"]["outcome"] or "approved" not in stable["changedFields"]:
            raise ValueError(f"{gid}: same-decision example does not support a different offered amount")
    if cases[gid][control["app_id"]]["changedFields"]:
        raise ValueError(f"{gid}: the unchanged example has a differing output")
    if driver["denominator"] != g["decision_changed"] or control["all_fields"] != g["matched"]-g["any_output_changed"]:
        raise ValueError(f"{gid}: narrative denominators disagree with portfolio results")
payload = {"residual":residual,"drivers":drivers,"growth":growth,"mechanisms":mechanisms,"decisionGroups":decision_groups,"summary":summary,"narratives":narratives,"audit":audit,"cases":cases,"phrases":phrases,"rule":rule,"sizing":sizing,"traces":compact_traces,"swap":control_test}
payload_json = json.dumps(payload,ensure_ascii=False,separators=(",",":")).replace("<","\\u003c")
template = Path(__file__).with_name("campaign_template.html").read_text(encoding="utf-8")
if template.count("__DATA__") != 1:
    raise ValueError("Missing or repeated data placeholder")
if template.count("__POLICY_EXPLAINER__") != 1:
    raise ValueError("Missing or repeated policy explanation script.")
template = template.replace("__OPENING_CASE__", opening_html(opening_case(build)))
page = template.replace("__POLICY_EXPLAINER__", explainer).replace("__DATA__", payload_json)
# Keep saved campaign URLs working alongside the tool's main entry point.
for name in ("index.html", "campaign.html"):
    (build / name).write_text(page, encoding="utf-8")
