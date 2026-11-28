"""Verify the decision-engine audit against the archived campaign, then challenge its claims.

From the extracted full kit:
    python reproduction/verify_engine_quality.py . --output ../quality-verification.json
"""
import argparse
from collections import Counter
import base64
import csv
import gzip
import hashlib
from decimal import Decimal, ROUND_FLOOR
from html import unescape
from html.parser import HTMLParser
import json
from pathlib import Path
import re
import struct
from urllib.parse import parse_qs, urlsplit

HEADING = "How well did the CDS decision engine work?"
CASE_LINKS = {("CG06", "APP-00001308"), ("CG20", "APP-00000001"), ("CG04", "APP-00000677")}


def require(condition, detail):
    if not condition:
        raise ValueError(detail)


def read(path):
    return json.loads(path.read_text(encoding="utf-8"))


def read_lookup(kit, key):
    raw = (kit / "drill-data" / (key + ".js")).read_text(encoding="utf-8")
    prefix = "window.CDSCampaignPayload("
    require(raw.startswith(prefix) and raw.strip().endswith(");"), f"Unexpected lookup format: {key}")
    name, data = json.loads("[" + raw.strip()[len(prefix):-2] + "]")
    require(name == key, f"Unexpected lookup identity: {key}")
    return data


def lookup_index(kit, meta, group):
    compressed = base64.b64decode(read_lookup(kit, "index-" + group), validate=True)
    raw = gzip.decompress(compressed)
    expected = meta["indexes"][group]
    require(len(raw) == expected["uncompressedBytes"] == 3 * meta["applications"] and
            hashlib.sha256(compressed).hexdigest() == expected["sha256"], f"Corrupt archived outcome index: {group}")
    return raw[2::3]


def verify_rounding(kit):
    traces = read(kit / "cg06_application_traces.json")
    original_policy = read(kit / "cg06_rule_check.json")
    crossed_floor = []
    recovered = {}
    binding = Counter()
    example = {}
    for app, row in traces.items():
        request, ceiling, minimum, increment = [Decimal(row[key]) for key in
            ("request", "unrounded_ceiling", "minimum_viable", "increment")]
        original = (ceiling / increment).to_integral_value(rounding=ROUND_FLOOR) * increment
        alternative = (ceiling / 100).to_integral_value(rounding=ROUND_FLOOR) * 100
        require(original == Decimal(row["rounded_ceiling"]), f"Original rounded ceiling differs for {app}")
        require((row["expected_baseline"], row["expected_challenger"]) == ("MANUAL_REVIEW", "DECLINE"),
                f"Unexpected archived disposition at {app}")
        require(not (0 < original < request and minimum <= original <= ceiling),
                f"Original failed-structure cohort contains a feasible amount at {app}")
        # The saved ceiling is the minimum of the requested amount/product cap,
        # payment limit and expected-loss limit. Preserve it for the alternative.
        if original < minimum <= ceiling:
            crossed_floor.append(app)
        if 0 < alternative < request and minimum <= alternative <= ceiling:
            recovered[app] = alternative
            binding.update(row["binding_limit"])
        if app == "APP-00001308":
            example = dict(request=str(request), minimum=f"{minimum:.2f}", original=f"{original:.2f}",
                           alternative=f"{alternative:.2f}", unrounded_ceiling=str(ceiling))
    meta = read_lookup(kit, "meta")
    packed = lookup_index(kit, meta, "CG06")
    review_to_decline = meta["categories"].index("MANUAL_REVIEW") * 4 + meta["categories"].index("DECLINE")
    original_membership = {f"APP-{i:08d}" for i, code in enumerate(packed, 1) if code == review_to_decline}
    require(original_membership == set(traces), "CG06 trace membership differs from the recorded decision index")
    source_position = meta["runSource"][meta["groups"]["CG06"][0]]
    pd, lgd = [meta["sourceFields"].index(field) for field in ("pd", "lgd")]
    loss = Decimal(0)
    ids = {int(app[4:]):amount for app,amount in recovered.items()}
    for shard in meta["shards"]:
        relevant = [i for i in ids if shard["first"] <= i <= shard["last"]]
        if not relevant:
            continue
        blob = base64.b64decode(read_lookup(kit, "shard-" + str(shard["first"])), validate=True)
        require(hashlib.sha256(blob).hexdigest() == shard["sha256"], "Corrupt application metrics shard")
        rows = json.loads(gzip.decompress(blob), parse_float=Decimal)["rows"]
        for i in relevant:
            sources, refs, _, _ = rows[i - shard["first"]]
            vector = sources[refs[source_position]]
            loss += ids[i] * vector[pd] * vector[lgd]
    principal = sum(recovered.values())
    require(principal == 5842700 and loss.quantize(Decimal("0.01")) == Decimal("323481.60"),
            "Source-derived hypothetical principal or modeled loss differs")
    counts = original_policy["counts"]
    require(len(traces) == counts["expected_and_observed"] == 2219, "CG06 cohort size differs")
    require(len(crossed_floor) == 75 and len(recovered) == 65 and set(recovered) <= set(crossed_floor),
            "CG06 rounding sensitivity does not match the archived affected cohort")
    require(example["request"] == "17067.92" and example["minimum"] == "8533.96" and
            example["original"] == "8500.00" and example["alternative"] == "8700.00" and
            "APP-00001308" in recovered, "CG06 featured application does not support the described test")
    return {"affected": len(traces), "lost_to_original_rounding": len(crossed_floor),
            "meet_amount_conditions_at_100": len(recovered), "recovered_binding_limits": dict(binding),
            "aggregate_feasible_amount":f"{principal:.2f}","modeled_loss_sum_then_round":f"{loss:.2f}",
            "example": example}


def verify_policy_evidence(kit):
    campaign = read(kit / "campaign.json")
    comparisons = {g["id"]: g for g in campaign["groups"]}
    replay = read(kit / "reproduction/all_policy_drivers.json")
    reason = read(kit / "reproduction/residual_policy.json")
    native = read(kit / "reproduction/audit/native_policy_label_validation.json")
    sums = Counter()
    cg20_pattern_n = None
    meta = read_lookup(kit, "meta")
    for key, group in replay["groups"].items():
        rule_codes = [code for (code,) in struct.iter_unpack("<H", base64.b64decode(group["app_codes"]))]
        require(len(rule_codes) == comparisons[key]["matched"], f"Missing matched applications at {key}")
        pairs = lookup_index(kit, meta, key)
        require(all((pair >> 2 != pair & 3) == (group["rules"][code]["result"] == "decision")
                    for pair, code in zip(pairs, rule_codes)),
                f"Rule assignment differs from the observed changed-decision membership: {key}")
        distribution = Counter(rule_codes)
        for code, n in distribution.items():
            rule = group["rules"][code]
            if rule["result"] != "decision":
                continue
            sums["changed"] += n
            solutions = rule["minimal_setting_sets"]
            if ["product amount limit"] in solutions:
                sums["cap_sufficient"] += n
                sums["cap_exclusive" if len(solutions) == 1 else "cap_with_alternative"] += n
            if key == "CG20" and code == rule_codes[0]:
                require(rule["decision_only_minimal_setting_sets"] == [["expanded counteroffer eligibility"]]
                        and [set(s) for s in solutions] == [
                            {"expanded counteroffer eligibility", "counteroffer sizing rules", "product amount limit"}],
                        "CG20 application 1 no longer has the published explanation")
                cg20_pattern_n = n
        if key == "CG04":
            exact = group["rules"][rule_codes[677-1]]["minimal_setting_sets"]
            require({tuple(g) for g in exact} == {("product amount limit",), ("requested payment limits",)},
                    "CG04 application 677 does not have both independently sufficient explanations")
    require(sums == dict(changed=104492, cap_sufficient=50150, cap_exclusive=50023, cap_with_alternative=127),
            f"Changed-decision attribution differs: {sums}")
    require(cg20_pattern_n == 2667, "CG20 exact pattern membership differs")
    example = read(kit / "reproduction/cg20_interaction_case.json")
    options = {frozenset(s["challenger_families"]): s for s in example["substitutions"]}
    require(options[frozenset(["expanded counteroffer eligibility"])]["approved_cents"] == 2000000
            and max(example["substitutions"],key=lambda s:len(s["challenger_families"]))["approved_cents"] == 1750000,
            "CG20 archived offer amounts differ")
    source = reason["source_checks"]
    require(len(comparisons) == 20 and replay["paired_side_checks"] == 2*sum(g["matched"] for g in comparisons.values())
            == 2000000 and replay["endpoint_disagreements"] == 0,
            "Endpoint replay evidence differs")
    require(source["paired_endpoint_slots_compared"] == 6000000 and source["observed_slot_mismatches"] == 0
            and native["stratified_applications"] == 2246 and native["native_endpoint_or_attribution_disagreements"] == 0,
            "Reason or native replay controls differ")
    case = next(code for n, code in reason["groups"]["CG02"]["records"] if n == 636)
    trace = reason["traces"][case]
    reason_ranks = [1 + [reason["reason_codes"][i] for i in trace[side + "_eligible"]]
                    .index("COUNTEROFFER_MULTIPLE_CONSTRAINTS") for side in ("baseline", "challenger")]
    require(reason_ranks == [3,4], "CG02 application 636 reason ranks differ")
    with (kit / "reproduction/cutoff_validation/native_cases.csv").open(encoding="utf-8", newline="") as f:
        probes = {(r["application_id"], r["position"]):(Decimal(r["setting"]),r["sql_outcome"],r["sql_path"])
                  for r in csv.DictReader(f) if r["group"] == "CG02" and r["side_run"] == comparisons["CG02"]["baseline_run"]
                  and r["gate"] == "decline_min_dti" and r["position"] in {"original", "at", "above"}
                  and r["application_id"] in {"APP-00010877","APP-00007635"}}
    for app in ("APP-00010877","APP-00007635"):
        for position, cutoff in (("original","0.6000"),("at","0.6001"),("above","0.6002")):
            setting, result, path = probes[app,position]
            require(setting == Decimal(cutoff) and result == ("MANUAL_REVIEW" if
                    (app,position)==("APP-00010877","above") else "DECLINE"), f"CG02 cutoff changed for {app} {position}")
            if (app,position)==("APP-00007635","above"):
                require(path == "HARD_POLICY_STOP", "Independent hard stop missing")
    return {**dict(sums),"cg20_exact_pattern":cg20_pattern_n,"cg20_example_dollars":[20000,17500],
            "matched_comparisons":sum(g["matched"] for g in comparisons.values()),
            "verified_endpoint_sides":replay["paired_side_checks"],"stratified_native_cases":native["stratified_applications"],
            "verified_reason_slots":source["paired_endpoint_slots_compared"],"cg02_reason_ranks":reason_ranks,
            "cg02_original_and_counterfactual_floor_checks":len(probes)}


class QualitySection(HTMLParser):
    """Read only the visible section, leaving navigation and other studies out."""
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.sections = 0
        self.depth = 0
        self.words = []
        self.links = []
        self.anchors = []

    def handle_starttag(self, tag, attrs):
        attributes = dict(attrs)
        if tag == "section":
            if self.depth:
                self.depth += 1
            elif attributes.get("id") == "engine-quality":
                self.depth = 1
                self.sections += 1
        if self.depth and tag == "a":
            self.links.append(attributes.get("href", ""))
        if self.depth and attributes.get("id"):
            self.anchors.append(attributes["id"])

    def handle_endtag(self, tag):
        if tag == "section" and self.depth:
            self.depth -= 1

    def handle_data(self, data):
        if self.depth:
            self.words.append(data)


def section_html(document):
    parsed = QualitySection()
    parsed.feed(document)
    require(parsed.sections == 1 and parsed.depth == 0, "Expected one complete section with id=engine-quality")
    return " ".join(" ".join(parsed.words).split()), parsed.links


def section_markdown(document):
    match = re.search(rf"^## {re.escape(HEADING)}\s*$", document, re.M)
    require(match, "Missing audit heading in Markdown")
    section = re.split(r"^## ", document[match.end():], maxsplit=1, flags=re.M)[0]
    links = re.findall(r"\[[^\]]+\]\(([^\s)]+)\)", section)
    text = re.sub(r"\[([^\]]+)\]\([^)]+\)", r"\1", section).replace("**", "").replace("`", "")
    return " ".join((HEADING + " " + text).split()), links


def require_number(text, value):
    # Boundaries distinguish a count of 65 from 165, a fragment of an ID or a larger amount.
    require(re.search(r"(?<![\d,.])" + re.escape(value) + r"(?!\d|[,.]\d)", text),
            f"Missing verified value in the decision-engine section: {value}")


def check_section(text, links, rounding, policy):
    require(HEADING in text, "Wrong audit title")
    for n in (rounding["affected"], rounding["lost_to_original_rounding"], rounding["meet_amount_conditions_at_100"],
              policy["cg20_exact_pattern"], policy["cap_sufficient"], policy["cap_exclusive"], policy["cap_with_alternative"]):
        require_number(text, f"{n:,}")
    app = rounding["example"]
    for key in ("request", "minimum", "original", "alternative"):
        n = Decimal(app[key])
        require_number(text, f"${n:,.2f}" if n % 1 else f"${n:,.0f}")
    for label, key in (("After standard rounding","original"), ("Minimum viable offer","minimum"),
                       ("With a $100 step","alternative")):
        value = Decimal(app[key])
        amount = f"${value:,.2f}" if value % 1 else f"${value:,.0f}"
        require(re.search(re.escape(label) + r"\s*\|?\s*" + re.escape(amount), text),
                f"Amount attached to the wrong role: {label}")
    require_number(text, f"${Decimal(rounding['aggregate_feasible_amount']):,.0f}")
    require_number(text, f"${Decimal(rounding['modeled_loss_sum_then_round']):,.0f}")
    require(re.search(r"cap reproduced " + f"{policy['cap_sufficient']:,} of the campaign.s {policy['changed']:,}",
                      text) and f"{policy['cap_exclusive']:,} the cap was the only minimal explanation" in text,
            "Cap-only and alternate explanations are attributed to the wrong membership")
    require("failed CG06 counteroffers only" in text and "expected loss are modeled" in text and
            re.search(r"no observed acceptance, repayment or profit", text),
            "Scope of the offline test or unobserved customer outcomes is missing")
    for d in policy["cg20_example_dollars"]:
        require_number(text, f"${d:,.0f}")
    witnessed = set()
    for link in links:
        u = urlsplit(unescape(link))
        q = parse_qs(u.fragment)
        if "app" in q:
            require(u.path == "campaign.html" and not u.netloc and "group" in q and
                    len(q["group"]) == len(q["app"]) == 1, f"Wrong application route: {link}")
            group, application = q["group"][0], q["app"][0]
            witnessed.add((group, application))
    require(CASE_LINKS <= witnessed, f"Missing source application link(s): {sorted(CASE_LINKS - witnessed)}")
    if "APP-00000636" in text:
        require(("CG02","APP-00000636") in witnessed, "Missing ranked-reason trace")
    evidence_targets = {"reproduction/audit/cds_rounding_quality.json", "reproduction/audit/audit_cds_rounding.py",
                        "run-your-own.html#engine-audit-replay", "VALIDATION.md"}
    require(evidence_targets <= set(links), "Missing engine quality reproduction or evidence link")
    return witnessed


def verify(kit):
    rounding = verify_rounding(kit)
    policy = verify_policy_evidence(kit)
    formats = {"HTML": section_html((kit / "campaign-insights.html").read_text(encoding="utf-8")),
               "Markdown": section_markdown((kit / "CAMPAIGN_FINDINGS.md").read_text(encoding="utf-8"))}
    links_by_format = {}
    mutations = []
    for form, (text, links) in formats.items():
        links_by_format[form] = sorted("/".join(pair) for pair in check_section(text, links, rounding, policy))
        wrong_case = [link.replace("APP-00001308", "APP-00000039") for link in links]
        for name, corrupted, targets in (
            ("recovered count changed", re.sub(r"(?<![\d,.])65(?!\d|[,.]\d)", "64", text), links),
            ("counterfactual amount changed", text.replace("$8,700", "$8,800"), links),
            ("standard and alternative amounts reversed", text.replace("$8,500","@standard@").replace("$8,700","$8,500").replace("@standard@","$8,700"), links),
            ("exclusive and sufficient counts swapped", text.replace("50,150","@sufficient@").replace("50,023","50,150").replace("@sufficient@","50,023"), links),
            ("observed repayment claim substituted", text.replace("no observed acceptance","observed acceptance"), links),
            ("different borrower in same portfolio", text, wrong_case)):
            try:
                check_section(corrupted, targets, rounding, policy)
            except ValueError:
                mutations.append(f"{form}: {name}")
            else:
                raise ValueError(f"Altered {form} passed: {name}")
    return {"result": "pass", "scope": "Archived synthetic policy execution and offline amount sensitivity",
            "rounding": rounding, "policy": policy, "application_links": links_by_format,
            "rejected_display_mutations": mutations}


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("kit", type=Path, nargs="?", default=Path(__file__).resolve().parents[1])
    p.add_argument("--output", type=Path)
    args = p.parse_args()
    result = json.dumps(verify(args.kit), indent=2) + "\n"
    if args.output:
        args.output.write_text(result, encoding="utf-8")
    print(result, end="")
