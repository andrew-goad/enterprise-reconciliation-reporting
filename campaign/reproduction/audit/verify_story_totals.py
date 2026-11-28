"""Cross-check audit story denominators, dollar bridges and app coverage against the campaign replay."""
import argparse
import base64
from collections import Counter
from decimal import Decimal
import json
from pathlib import Path

def require(ok, message):
    if not ok:
        raise ValueError(message)

def validate(kit):
    def read(name):
        return json.loads((kit / name).read_text(encoding="utf-8"))
    campaign = read("campaign.json")
    stories = read("audit_stories.json")
    control = read("cg06_rule_check.json")
    traces = read("cg06_application_traces.json")
    groups = {row["id"]: row for row in campaign["groups"]}
    require(groups.keys() == stories.keys(), "Story group coverage differs")
    reason_patterns = 0
    for key, g in groups.items():
        story = stories[key]
        dist = story["reason_distribution"]
        observed = Counter()
        for row in dist:
            a, b = row["baseline_decision"], row["challenger_decision"]
            require(a != b and row["denominator"] == g["decision_changed"], f"{key} changed cohort")
            observed[a,b] += row["count"]
        expected = {(a,b):count for a,values in g["transitions"].items() for b,count in values.items() if a != b and count}
        require(dict(observed) == expected, f"{key} reason frequencies differ by transition")
        require(story["driver"]["count"] == max(r["count"] for r in dist), f"{key} reason ranking")
        unchanged = story["unchanged"]
        require(unchanged["all_fields"] == g["matched"] - g["any_output_changed"], f"{key} all outputs stable")
        require(unchanged["all_fields"] + unchanged["decision_only"] + g["decision_changed"] == g["matched"], f"{key} results do not partition the population")
        require(story["gained"]["total"] == g["gained"] and story["lost"]["total"] == g["lost"], f"{key} changed offer membership")
        bridge = story["principal_bridge"]
        require(bridge["retained_count"] + g["gained"] == g["challenger_offers"], f"{key} retained offers")
        require(bridge["retained_count"] + g["lost"] == g["baseline_offers"], f"{key} baseline offers")
        require(bridge["retained_before_cents"] + bridge["lost_cents"] == Decimal(g["baseline_amount"])*100, f"{key} baseline principal")
        require(bridge["retained_after_cents"] + bridge["gained_cents"] == Decimal(g["challenger_amount"])*100, f"{key} challenger principal")
        require(bridge["net_cents"] == Decimal(g["delta_amount"])*100 == bridge["gained_cents"] - bridge["lost_cents"] + bridge["retained_delta_cents"], f"{key} principal bridge")
        reason_patterns += len(dist)
    counts = control["counts"]
    n = counts["applications"]
    mask = base64.b64decode(control["expected_change_mask"]["payload"], validate=True)
    require(len(mask) == (n+7)//8, "Independent expectation mask length")
    targets = {f"APP-{num:08d}" for num in range(1,n+1) if mask[(num-1)//8] & (1 << ((num-1)%8))}
    require(set(traces) == targets and len(traces) == counts["expected_change"], "Individually traceable applications differ from independent expectations")
    require(counts["expected_and_observed"] + counts["wrong_transition"] + counts["expected_but_missing"] == len(traces), "Targeted applications need an outcome")
    require(counts["unchanged_as_expected"] + counts["unexpected_change"] == n - len(traces), "Untargeted applications need an outcome")
    return {"groups":len(groups), "recorded_reason_patterns_reconciled_to_transition_counts":reason_patterns,
            "portfolio_principal_bridges_checked_to_cents":len(groups), "cg06_individually_traceable_expectations":len(traces),
            "cg06_untargeted_memberships_checked":n-len(traces)}

if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("kit", type=Path)
    ap.add_argument("--output", type=Path)
    args = ap.parse_args()
    result = json.dumps(validate(args.kit), indent=2)
    if args.output:
        args.output.write_text(result+"\n", encoding="utf-8")
    print(result)
