"""Verify the strategy explanation index, all matrix partitions and the offline reader.

Run from the extracted kit with Playwright installed:
python reproduction/verify_driver_coverage.py . --chromium PATH --output ../driver-checks.json
"""
import argparse
import base64
from collections import Counter, defaultdict
import hashlib
import json
from pathlib import Path
import struct

from playwright.sync_api import sync_playwright
from verify_drill import decode, read_wrapper


def check(condition, message):
    if not condition:
        raise ValueError(message)


def app_id(seq):
    return f"APP-{seq:08d}"


def distribution(summary, codes, rules, reference, records, where):
    """Each saved example must have the stated class and belong to the selected archive slice."""
    patterns = summary["patterns"]
    expected = {pattern["label"]: pattern["count"] for pattern in patterns}
    check(len(patterns) == len(expected), f"{where}: repeated explanation label")
    check(expected == reference, f"{where}: exact explanation distribution disagrees")
    check(summary["count"] == sum(reference.values()) == len(records), f"{where}: count")
    check(summary["headline"].strip() and (not records or summary["detail"].strip()), f"{where}: empty narrative")
    for pattern in patterns:
        if pattern.get("example") is None:
            continue
        example = pattern["example"]
        seq = int(example.removeprefix("APP-"))
        check(example == app_id(seq) and seq in records and rules[codes[seq-1]]["label"] == pattern["label"],
              f"{where}: wrong example for {pattern['label']}")


def residual_distribution(bucket, seqs, lookup, traces, where):
    seqs = set(seqs)
    patterns = bucket["family_patterns"]
    expected = Counter(tuple(sorted(traces[lookup[seq]]["sufficient_family_masks"])) for seq in seqs)
    observed = {tuple(sorted(p["masks"])): p["count"] for p in patterns}
    check(len(observed) == len(patterns) and expected == observed, f"{where}: residual policy-family partition")
    for pattern in patterns:
        seq = int(pattern["example"].removeprefix("APP-"))
        check(seq in seqs and sorted(traces[lookup[seq]]["sufficient_family_masks"]) == sorted(pattern["masks"]),
              f"{where}: residual policy example")


def archive_partitions(kit):
    archive = kit / "drill-data"
    meta = read_wrapper(archive, "meta")
    outcomes = {g: decode(archive, "index-"+g, meta["indexes"][g]) for g in meta["groups"]}
    residual = json.loads((kit / "reproduction/residual_policy.json").read_text(encoding="utf-8"))
    drivers = json.loads((kit / "reproduction/all_policy_drivers.json").read_text(encoding="utf-8"))["groups"]
    check(set(drivers) == set(meta["groups"]), "Archive and policy comparison inventories differ")
    categories = meta["categories"]
    complete = range(1, meta["applications"] + 1)
    proof = {}
    totals = Counter()
    for group, item in sorted(drivers.items()):
        raw = base64.b64decode(item["app_codes"], validate=True)
        check(len(raw) == 2*len(complete), f"{group}: app-code byte length")
        codes = [r[0] for r in struct.iter_unpack("<H", raw)]
        rules = item["rules"]
        check(all(rule["label"].strip() and rule["detail"].strip() and rule["scope"].strip() for rule in rules),
              f"{group}: incomplete application explanations")
        check(len({r['label'] for r in rules}) == len(rules), f"{group}: duplicate rule labels")
        index = outcomes[group]
        check(len(index) == 3*len(complete), f"{group}: archived comparison index length")
        all_counts = Counter()
        cell_counts = defaultdict(Counter)
        cell_seqs = defaultdict(list)
        rule_seqs = defaultdict(list)
        same_terms_changes = defaultdict(list)
        other_marks = Counter()
        grouped_marks = defaultdict(Counter)
        residual_rows = dict(residual["groups"][group]["records"])
        check(len(residual_rows) == len(residual["groups"][group]["records"]), f"{group}: repeated residual application")
        stable = []
        terms_only = []
        moved = []
        for seq, code in enumerate(codes, 1):
            check(code < len(rules), f"{group}: invalid explanation {code} for {app_id(seq)}")
            i = (seq-1)*3
            low, high, transition = index[i:i+3]
            before, after = divmod(transition, len(categories))
            key = (categories[before], categories[after])
            mask = low | (high << 8)
            check(bool(mask & 1) == (before != after), f"{group} {app_id(seq)}: archived decision bit")
            same_terms = bool(mask) and not (mask & 3)
            check((seq in residual_rows) == same_terms, f"{group} {app_id(seq)}: residual cohort membership")
            if same_terms:
                trace = residual["traces"][residual_rows[seq]]
                sets = trace["sufficient_family_masks"]
                check(sets and len(set(sets)) == len(sets)
                      and all(0 < s < (1 << len(residual["policy_family_bits"])) for s in sets)
                      and not any(a != b and a & b == a for a in sets for b in sets),
                      f"{group} {app_id(seq)}: invalid minimal policy families for ranked reasons")
                if len(sets) > 1:
                    totals["reason_changes_with_alternative_sufficient_sets"] += 1
                elif sets[0].bit_count() == 1:
                    totals["reason_changes_with_one_sufficient_family"] += 1
                else:
                    totals["reason_changes_needing_a_joint_set"] += 1
                check(bool(mask & 256) == (trace["baseline_path"] != trace["challenger_path"]),
                      f"{group} {app_id(seq)}: changed decision path")
                same_terms_changes[key].append(seq)
                for field, bit in enumerate(meta["fieldNames"]):
                    if mask & (1 << field):
                        other_marks[bit] += 1
                        grouped_marks[key][bit] += 1
            label = rules[code]["label"]
            all_counts[label] += 1
            cell_counts[key][label] += 1
            cell_seqs[key].append(seq)
            rule_seqs[code].append(seq)
            if before != after:
                moved.append(seq)
            elif mask:
                terms_only.append(seq)
            else:
                stable.append(seq)
        rr = residual["groups"][group]
        residual_distribution(rr, residual_rows, residual_rows, residual["traces"], group)
        check(len(residual_rows) == rr["n"] and all(other_marks[k] == n for k,n in rr["fields"].items())
              and other_marks["decision_path"] == rr["routes_changed"], f"{group}: explanation-only portfolio totals")
        distribution(item["portfolio"], codes, rules, all_counts, complete, group)
        cells = {}
        sample_seqs = set()
        check(set(item['cells']) == set(categories), f"{group}: cell row inventory")
        for before in categories:
            check(set(item['cells'][before]) == set(categories), f"{group}: cell column inventory")
            for after in categories:
                key = (before, after)
                bucket = cell_seqs[key]
                cell = item["cells"][before][after]
                distribution(cell, codes, rules, cell_counts[key], set(bucket), f"{group} {key}")
                cells["/".join(key)] = {"headline":cell["headline"], "detail":cell["detail"], "count":cell["count"], "patterns":[[p["label"],p["count"]] for p in cell["patterns"]]}
                remaining = same_terms_changes[key]
                cells["/".join(key)]["residual_count"] = len(remaining)
                if before == after:
                    rc = rr["cells"][before]
                    residual_distribution(rc, remaining, residual_rows, residual["traces"], f"{group} {key}")
                    check(len(remaining) == rc["n"] and all(grouped_marks[key][k] == n for k,n in rc["fields"].items())
                          and grouped_marks[key]["decision_path"] == rc["routes_changed"],
                          f"{group} {key}: explanation-only cell totals")
                if remaining:
                    sample_seqs.add(remaining[len(remaining)//2])
                if bucket:
                    # Interior non-curated samples exercise ordinary application search and multiple raw-data shards.
                    sample_seqs.add(bucket[len(bucket)//2])
                    totals["populated_cells"] += 1
                else:
                    totals["empty_cells"] += 1
        for seqs in [*rule_seqs.values(), stable, terms_only, moved]:
            if seqs:
                sample_seqs.add(seqs[len(seqs)//2])
        ids = []
        for seq in sorted(sample_seqs):
            rule = rules[codes[seq-1]]
            before, after = divmod(index[(seq-1)*3+2], len(categories))
            reasons = {}
            if seq in residual_rows:
                trace = residual["traces"][residual_rows[seq]]
                reasons = {side:[residual["reason_codes"][i] for i in trace[side+"_eligible"]] for side in ("baseline","challenger")}
            ids.append({"id":app_id(seq), "reasons":reasons, "label":rule["label"], "detail":rule["detail"], "scope":rule["scope"],
                        "before":categories[before], "after":categories[after], "residual":seq in residual_rows,
                        "field_count":int.from_bytes(index[(seq-1)*3:(seq-1)*3+2], "little").bit_count()})
        # Make browser classification comparable by hashing an ordered numeric code for every application.
        proof[group] = {"digest":hashlib.sha256(raw).hexdigest(), "count":len(complete),
                        "residual_count":len(residual_rows), "portfolio":item["portfolio"]["headline"], "portfolio_detail":item["portfolio"]["detail"],
                        "patterns":[[p["label"],p["count"]] for p in item["portfolio"]["patterns"]],
                        "cells":cells, "cases":ids, "rules":rules}
        totals.update(pairs=len(complete), groups=1, sampled_apps=len(ids), stable_pairs=len(stable),
                      same_decision_other_change=len(terms_only), changed_decision=len(moved), rule_patterns=len(rules), unchanged_decision_and_amount_other_fields_changed=len(residual_rows))
    return proof, totals


def browser(kit, check_data, chromium):
    with sync_playwright() as engine:
        browser = engine.chromium.launch(executable_path=chromium, args=["--no-sandbox"])
        context = browser.new_context(viewport={"width": 1320, "height": 900}, offline=True)
        page = context.new_page()
        errors, network = [], []
        page.on("pageerror", lambda error: errors.append(str(error)))
        page.on("request", lambda req: network.append(req.url) if req.url.startswith(("http:", "https:")) else None)
        page.goto((kit/"index.html").as_uri(), wait_until="load")
        page.locator("#list tr").first.wait_for()
        for group, expected in check_data.items():
            page.select_option("#group", group)
            actual = page.evaluate(r"""async ([group, exp]) => {
                function text(id) { return document.getElementById(id).textContent.trim() }
                function equal(actual, expect, what) { if (actual !== expect) throw Error(group+" "+what+": "+actual+" != "+expect) }
                function checkPatterns(level, expected) {
                    const selector = "#"+level+"-driver-patterns > li,#"+level+"-driver-more ul > li";
                    const got = Array.from(document.querySelectorAll(selector), el => [
                        el.querySelector("span").textContent.trim(),Number(el.querySelector("strong").textContent.replaceAll(",",""))]);
                    equal(JSON.stringify(got), JSON.stringify(expected), level+" rendered rule counts");
                }
                const classes = new Map(exp.rules.map((r,code)=>[r.label,code]));
                const encoded = new Uint8Array(exp.count*2);
                const view = new DataView(encoded.buffer);
                for (let seq=1; seq<=exp.count; seq++) {
                    const id = "APP-"+String(seq).padStart(8, "0");
                    const rule = applicationDriver(group,id);
                    const code = classes.get(rule.label);
                    if (code===undefined) throw Error(group+" "+id+" unknown rule "+rule.label);
                    equal(rule.detail,exp.rules[code].detail,id+" lookup detail");
                    equal(rule.scope,exp.rules[code].scope,id+" lookup scope");
                    view.setUint16((seq-1)*2,code,true);
                }
                const hash = Array.from(new Uint8Array(await crypto.subtle.digest("SHA-256",encoded)), x=>x.toString(16).padStart(2,"0")).join("");
                equal(hash,exp.digest,"rendered lookup for all original IDs");
                function checkResidual(level,count) {
                    const section = document.getElementById(level+"-residual");
                    equal(section.hidden,!count,level+" ranked reason cohort visibility");
                    if (count) equal(section.textContent.includes(count.toLocaleString("en-US")+" applications"),true,level+" ranked reason cohort count");
                }
                checkPatterns("portfolio", exp.patterns);
                checkResidual("portfolio", exp.residual_count);
                equal(text("portfolio-driver-head"), exp.portfolio, "portfolio headline");
                equal(text("portfolio-driver-detail"), exp.portfolio_detail, "portfolio detail");
                for (const [key, cell] of Object.entries(exp.cells)) {
                    document.querySelector('[data-cells="'+key+'"] button').click();
                    equal(document.getElementById("cell-content").hidden, !cell.count, key+" empty state");
                    if (cell.count) {
                        checkPatterns("cell", cell.patterns);
                        checkResidual("cell", cell.residual_count);
                        equal(text("cell-driver-head"), cell.headline, key+" headline");
                        equal(text("cell-driver-detail"), cell.detail, key+" detail");
                    }
                }
                for (const item of exp.cases) {
                    document.getElementById("app-id").value = item.id;
                    document.getElementById("search").requestSubmit();
                    const until = performance.now() + 15000;
                    while(text("rec-id") !== item.id || !document.getElementById("app-driver-head").textContent.trim()) {
                        if (performance.now()>until) throw Error(group+" timeout loading "+item.id);
                        await new Promise(resolve => setTimeout(resolve, 2));
                    }
                    const names = {APPROVE:"Approve", COUNTEROFFER:"Counteroffer", MANUAL_REVIEW:"Manual review", DECLINE:"Decline"};
                    equal(text("rec-lead").replace(/\s+/g," "), "Baseline: "+names[item.before]+" · Challenger: "+names[item.after], item.id+" archived decisions");
                    equal(text("rec-context").endsWith(item.field_count+" of ten recorded outputs changed."), true, item.id+" changed field count");
                    if (item.field_count > 0) equal(text("rec-assurance").includes("All ten measured outputs agree"), false, item.id+" unchanged disclosure");
                    const ranks = document.getElementById("app-ranked-reasons");
                    equal(ranks.hidden, !item.residual, item.id+" ranked reason evidence");
                    if (item.residual) {
                        equal(!!text("ranking-change"), true, item.id+" ranked reason explanation");
                        for (const side of ["baseline","challenger"]) {
                            const got = Array.from(document.querySelectorAll("#ranking-"+side+" li"),e=>e.textContent.trim().toLowerCase());
                            const expected = item.reasons[side].map(code=>code.replace(/^(POLICY_STOP|MANUAL_REVIEW|COUNTEROFFER)_/,"").toLowerCase().replaceAll("_"," "));
                            equal(JSON.stringify(got),JSON.stringify(expected),item.id+" "+side+" reason order");
                        }
                    }
                    equal(text("app-driver-head"), item.label, item.id+" class");
                    equal(text("app-driver-detail"), item.detail, item.id+" evidence");
                    equal(text("app-driver-scope"), item.scope, item.id+" scope");
                }
                return true;
            }""", [group, expected])
            check(actual, f"{group}: browser walk failed")
        check(not errors and not network, f"Unexpected reader errors or online requests: {errors} {network}")
        context.close()
        browser.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("kit", type=Path)
    parser.add_argument("--chromium")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    kit = args.kit.resolve()
    proof, totals = archive_partitions(kit)
    browser(kit, proof, args.chromium)
    result = dict(totals)
    result.update(complete_browser_lookup_count=totals["pairs"], archived_decision_index_cross_checked=True, exact_pattern_totals_at_both_levels=True,
                  sampled_application_labels_details_and_scopes_checked_in_browser=True, online_requests=0, page_errors=0)
    args.output.write_text(json.dumps(result, indent=2)+"\n", encoding="utf-8")
    print(json.dumps(result))


if __name__ == "__main__":
    main()
