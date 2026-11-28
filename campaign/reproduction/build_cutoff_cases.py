"""Build the cutoff study against pinned CDS, using the release's section 5–9 policy replay."""

import argparse
import base64
import os
import tempfile
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR
import json
from pathlib import Path
import sys

import numpy as np

GATES = (
    ("approve_max_estimated_pd_proxy", "pd", "Modeled default risk for approval", 6, "<="),
    ("approve_max_dti", "dti", "Debt-to-income for approval", 4, "<="),
    ("decline_min_dti", "dti", "Severe debt-to-income decline", 4, ">="),
)
NEIGHBORHOOD = Decimal("0.005")


def require(condition, message):
    if not condition:
        raise ValueError(message)


def grid_values(values, scale):
    rounded = np.rint(values * scale).astype(np.int64)
    require(
        np.allclose(rounded / scale, values, rtol=0, atol=1e-13),
        "Source has higher precision than declared grid",
    )
    return rounded


def decimal_string(ticks, places):
    return format(Decimal(int(ticks)).scaleb(-places), f".{places}f")


def threshold_ticks(value, scale):
    ticks = Decimal(str(value)) * scale
    require(ticks == ticks.to_integral_value(), "Policy cutoff falls between published input ticks")
    return int(ticks)


def case_data(index, *, observed, cutoff, places, actual_path, probes, tied, module):
    baseline, challenger, current = actual_path

    def readable(value):
        return None if value < 0 else module.DECISIONS[value]

    tested = [int(values[index]) for values in probes if values[index] >= 0]
    return {
        "id": f"APP-{index + 1:08d}",
        "observed_value": decimal_string(observed[index], places),
        "signed_distance": decimal_string(observed[index] - cutoff, places),
        "tied_at_distance": int(tied),
        "baseline_decision": module.DECISIONS[module.ROUTE_DECISION[baseline[index]]],
        "challenger_decision": module.DECISIONS[module.ROUTE_DECISION[challenger[index]]],
        "actual_route": module.ROUTES[current[index]],
        "replay_below": readable(probes[0][index]),
        "replay_at": readable(probes[1][index]),
        "replay_above": readable(probes[2][index]),
        "valid_probes": len(tested),
        "decision_changes_across_gate": len(set(tested)) > 1,
    }


def evaluate_gate(d, config, spec, module, original):
    parameter, field, label, places, operator = spec
    scale = 10**places
    ticks = grid_values(d[field], scale)
    cutoff = threshold_ticks(config[parameter], scale)
    gaps = ticks - cutoff
    close = np.abs(gaps) <= int(NEIGHBORHOOD * scale)
    require(close.any(), "No eligible observations")
    neighbors = {}
    selected = close.copy()
    for name, eligible in (("below", gaps < 0), ("at", gaps == 0), ("above", gaps > 0)):
        hits = np.flatnonzero(eligible)
        if not len(hits):
            neighbors[name] = None
            continue
        dist = np.min(np.abs(gaps[hits]))
        tied = hits[np.abs(gaps[hits]) == dist]
        neighbors[name] = (int(tied[0]), len(tied))
        selected[tied[0]] = True
    selected_ids = np.flatnonzero(selected)
    inputs = {k: v[selected_ids] for k, v in d.items()}
    base_config = {k: (v[selected_ids] if isinstance(v, np.ndarray) else v) for k, v in config.items()}
    local_ticks = ticks[selected_ids]
    probes = []
    for delta in (-1, 0, 1):
        probe_values = local_ticks + delta
        if parameter == "approve_max_estimated_pd_proxy":
            valid = (probe_values >= 0) & (
                probe_values < threshold_ticks(config["counteroffer_max_estimated_pd_proxy"], scale)
            )
        elif parameter == "approve_max_dti":
            valid = (probe_values >= 0) & (
                probe_values < threshold_ticks(config["review_max_dti"], scale)
            )
        else:
            valid = (probe_values >= threshold_ticks(config["review_max_dti"], scale)) & (
                probe_values <= 2 * scale
            )
        decisions = np.full(len(ticks), -1, dtype="int8")
        if valid.any():
            probe_inputs = {k: v[valid] for k, v in inputs.items()}
            experiment = {
                k: (v[valid] if isinstance(v, np.ndarray) else v) for k, v in base_config.items()
            }
            experiment[parameter] = probe_values[valid] / scale
            route, _ = module.compute(probe_inputs, experiment)
            decisions[selected_ids[valid]] = module.ROUTE_DECISION[route]
        probes.append(decisions)
    # A probe equal to the recorded policy cutoff must reproduce the archived decision.
    for delta, observed_codes in zip((-1, 0, 1), probes, strict=True):
        exact = selected & (ticks + delta == cutoff)
        require(
            np.array_equal(observed_codes[exact], module.ROUTE_DECISION[original[exact]]),
            "Adjoining probe disagrees with original decision",
        )
    all_valid = close & (probes[0] >= 0) & (probes[1] >= 0) & (probes[2] >= 0)
    changed = all_valid & ((probes[0] != probes[1]) | (probes[1] != probes[2]))
    displays = []
    decisions = module.ROUTE_DECISION[original]
    for code, decision in enumerate(module.DECISIONS):
        candidates = np.flatnonzero(changed & (decisions == code))
        if not len(candidates):
            continue
        nearest = np.min(np.abs(gaps[candidates]))
        tied = candidates[np.abs(gaps[candidates]) == nearest]
        displays.append((int(tied[0]), len(tied), decision, len(candidates)))
    facts = {
        "parameter": parameter,
        "input": field,
        "label": label,
        "unit": "ratio",
        "display_unit": "percent",
        "product": "all",
        "operator": operator,
        "cutoff": decimal_string(cutoff, places),
        "step": decimal_string(1, places),
        "lower_count": int(np.sum(gaps < 0)),
        "equal_count": int(np.sum(gaps == 0)),
        "upper_count": int(np.sum(gaps > 0)),
        "within_neighborhood": int(np.sum(close)),
        "sensitive_within_neighborhood": int(np.sum(changed)),
        "stable_within_neighborhood": int(np.sum(all_valid & ~changed)),
        "incomplete_triplets_within_neighborhood": int(np.sum(close & ~all_valid)),
    }
    return facts, ticks, cutoff, places, neighbors, displays, probes


def approval_edge(d, config, module, actual, manifest, archived_path):
    """Find the nearest original approval below the risk review band's lower edge."""
    parameter = "approve_max_estimated_pd_proxy"
    fixed = Decimal(str(config[parameter]))
    buffer = Decimal(str(config["borderline_threshold_buffer_pct"]))
    original_edge = fixed * (1 - buffer)
    ticks = grid_values(d["pd"], 10**6)
    threshold = original_edge * 10**6
    eligible = np.flatnonzero(
        (actual == module.ROUTES.index("APPROVE_AS_REQUESTED")) & (ticks < float(threshold))
    )
    require(len(eligible) > 0, "No original approval below review band")
    best = int(np.max(ticks[eligible]))
    tied = eligible[ticks[eligible] == best]
    index = int(tied[0])
    risk = Decimal(best).scaleb(-6)
    # First six-place threshold on the inward side when lowering the original nominal limit.
    first = int((risk * 10**6 / (1 - buffer)).to_integral_value(rounding=ROUND_FLOOR))
    inputs = {k: v[[index]] for k, v in d.items()}
    local = {k: (v[[index]] if isinstance(v, np.ndarray) else v) for k, v in config.items()}
    outcomes = []
    for tick in (threshold_ticks(fixed, 10**6), first + 1, first):
        probe = Decimal(tick).scaleb(-6)
        require(
            0 <= probe < Decimal(str(config["counteroffer_max_estimated_pd_proxy"])),
            "Probe blocked by configuration",
        )
        cutoff = dict(local)
        cutoff[parameter] = float(probe)
        route, cents = module.compute(inputs, cutoff)
        outcomes.append(
            {
                "nominal_cutoff": format(probe, ".6f"),
                "effective_lower_edge": format(probe * (1 - buffer), "f"),
                "decision": module.DECISIONS[module.ROUTE_DECISION[route[0]]],
                "route": module.ROUTES[route[0]],
                "offer_cents": None if cents[0] < 0 else int(cents[0]),
            }
        )
    require(
        [x["decision"] for x in outcomes] == ["APPROVE", "APPROVE", "MANUAL_REVIEW"],
        "Selected edge case did not cross into review",
    )
    required_steps = threshold_ticks(fixed, 10**6) - first
    # Test every intervening tick so the recorded 'first change' is empirical.
    for step in range(1, required_steps):
        perturbed = dict(local)
        perturbed[parameter] = (threshold_ticks(fixed, 10**6) - step) / 10**6
        probe_route, _ = module.compute(inputs, perturbed)
        require(
            module.DECISIONS[module.ROUTE_DECISION[probe_route[0]]] == "APPROVE",
            "Earlier outcome change at a different route cut",
        )
    _, right = manifest["groups"]["CG02"]
    return {
        "comparison": "CG02",
        "side": "baseline",
        "run": "M2-01",
        "parameter": parameter,
        "id": f"APP-{index+1:08d}",
        "observed_value": str(risk),
        "configured_cutoff": format(fixed, ".6f"),
        "buffer_ratio": str(buffer),
        "original_lower_edge": str(original_edge),
        "distance_below_edge": str(original_edge - risk),
        "tick": "0.000001",
        "nominal_steps_to_change": required_steps,
        "nearest_eligible_ties": len(tied),
        "original_approvals_below_edge": len(eligible),
        "baseline_decision": "APPROVE",
        "challenger_decision": module.DECISIONS[module.ROUTE_DECISION[archived_path[right, index]]],
        "original": outcomes[0],
        "last_unchanged": outcomes[1],
        "first_change": outcomes[2],
    }


def build(cds, kit):
    sys.path.insert(0, str(kit / "reproduction"))
    from audit import replay_policy_routes as module

    manifest, sources, archived_path, archived_cents, _ = module.load_archive(cds)
    settings = module.available_settings(cds)
    comparisons = []
    inputs_by_source = {}
    result_by_run = {}
    total_members = 0
    membership = {
        "schema_version": 1,
        "definition": "An actual application is in a named cutoff band on the selected side when the absolute distance to its configured cutoff is at most the greater of cutoff times the policy buffer and 0.000001. Any band on either side qualifies once for the comparison.",
        "encoding": "bit 0 is APP-00000001; low-order bit first within each byte; base64 standard alphabet",
        "application_count": module.N,
        "parameters": [spec[0] for spec in GATES],
        "runs": {},
        "comparisons": {},
    }
    margin = Decimal("0.0001")
    cleared = {
        "definition": "Actual approvals on the selected policy at or above lower band edge minus 0.01 percentage point and strictly below that lower edge. Eligible gates are approval modeled risk and approval debt-to-income. This analytical margin is measured in percentage points.",
        "margin_ratio": str(margin),
        "parameters": [spec[0] for spec in GATES[:2]],
        "runs": {},
        "comparisons": {},
    }
    membership["cleared_approval"] = cleared
    cleared_masks = {}
    run_masks = {}
    edge = None
    for comparison, (left, right) in sorted(manifest["groups"].items()):
        runs = [manifest["runs"][i] for i in (left, right)]
        require(manifest["runSource"][left] == manifest["runSource"][right], "Paired source mismatch")
        gates = []
        for side, position, run in zip(("baseline", "challenger"), (left, right), runs, strict=True):
            if run not in result_by_run:
                source = manifest["runSource"][position]
                if source not in inputs_by_source:
                    inputs_by_source[source] = module.get_inputs(manifest, sources, source)
                d = inputs_by_source[source]
                c = module.expand(settings[run], d["product"])
                actual, cents = module.compute(d, c)
                require(
                    np.array_equal(actual, archived_path[position])
                    and np.array_equal(cents, archived_cents[position]),
                    f"Archived route or offer did not replay for {run}",
                )
                result_by_run[run] = [evaluate_gate(d, c, spec, module, actual) for spec in GATES]
                buffer = Decimal(str(c["borderline_threshold_buffer_pct"]))
                coverage = {"buffer_ratio": str(buffer), "gates": []}
                union = np.zeros(module.N, dtype=bool)
                clear_union = np.zeros(module.N, dtype=bool)
                clear_coverage = {"gates": []}
                approved = module.ROUTE_DECISION[actual] == module.DECISIONS.index("APPROVE")
                for values in result_by_run[run]:
                    facts, ticks, cutoff, places, *_ = values
                    threshold = Decimal(facts["cutoff"])
                    radius = max(Decimal("0.000001"), threshold * buffer)
                    grid_radius = int((radius * 10**places).to_integral_value(rounding=ROUND_FLOOR))
                    selected = np.abs(ticks - cutoff) <= grid_radius
                    union |= selected
                    if facts["parameter"] in cleared["parameters"]:
                        edge_decimal = threshold - radius
                        lower_tick = int(
                            ((edge_decimal - margin) * 10**places).to_integral_value(
                                rounding=ROUND_CEILING
                            )
                        )
                        first_inside_tick = int(
                            (edge_decimal * 10**places).to_integral_value(rounding=ROUND_CEILING)
                        )
                        near_clear = approved & (ticks >= lower_tick) & (ticks < first_inside_tick)
                        clear_union |= near_clear
                        clear_coverage["gates"].append(
                            {
                                "parameter": facts["parameter"],
                                "lower_edge": format(edge_decimal, "f"),
                                "count": int(np.sum(near_clear)),
                                "bits": base64.b64encode(
                                    np.packbits(near_clear, bitorder="little").tobytes()
                                ).decode("ascii"),
                            }
                        )
                    coverage["gates"].append(
                        {
                            "parameter": facts["parameter"],
                            "cutoff": facts["cutoff"],
                            "band_radius": format(radius, "f"),
                            "count": int(np.sum(selected)),
                            "bits": base64.b64encode(
                                np.packbits(selected, bitorder="little").tobytes()
                            ).decode("ascii"),
                        }
                    )
                coverage["any_count"] = int(np.sum(union))
                membership["runs"][run] = coverage
                run_masks[run] = union
                clear_coverage["any_count"] = int(np.sum(clear_union))
                cleared["runs"][run] = clear_coverage
                cleared_masks[run] = clear_union
                if run == "M2-01":
                    edge = approval_edge(d, c, module, actual, manifest, archived_path)
            for evaluated in result_by_run[run]:
                facts, ticks, cutoff, places, neighbors, displays, probes = evaluated

                def get_case(idx, count):
                    return case_data(
                        idx,
                        observed=ticks,
                        cutoff=cutoff,
                        places=places,
                        actual_path=(archived_path[left], archived_path[right], archived_path[position]),
                        probes=probes,
                        tied=count,
                        module=module,
                    )

                study = {"side": side, "run": run, **facts}
                study["neighbors"] = {
                    key: (None if part is None else get_case(*part)) for key, part in neighbors.items()
                }
                study["demonstrations"] = []
                for index, count, decision, eligible_count in displays:
                    example = get_case(index, count)
                    example.update(selected_decision=decision, eligible_count=int(eligible_count))
                    study["demonstrations"].append(example)
                gates.append(study)
        comparisons.append(
            {"id": comparison, "baseline_run": runs[0], "challenger_run": runs[1], "gates": gates}
        )
        for layer, masks in [(membership, run_masks), (cleared, cleared_masks)]:
            r0, r1 = (masks[r] for r in runs)
            layer["comparisons"][comparison] = {
                "baseline_run": runs[0],
                "challenger_run": runs[1],
                "baseline_count": int(np.sum(r0)),
                "challenger_count": int(np.sum(r1)),
                "both_count": int(np.sum(r0 & r1)),
                "either_count": int(np.sum(r0 | r1)),
            }
        total_members += len(archived_path[left])
    return membership, {
        "approval_edge": edge,
        "schema_version": 1,
        "cds_commit": "ebd2b8e57f26d5ecc879690c1f513e347ce013dc",
        "method": {
            "neighborhood_ratio": "0.005",
            "nearest": "All 50,000 matched applications per run. Neighbors are the closest strictly below, exactly equal or strictly above the configured cutoff. Ties choose lowest numeric application ID.",
            "demonstrations": "Within 0.5 percentage point of the configured threshold, restrict to records whose three probe settings satisfy the original Section 3 ordering and bounds. Select the nearest outcome-sensitive observation separately for each recorded decision. Ties choose the lowest numeric application ID. Counts refer to the selected policy, criterion and conditioning group.",
            "sensitivity": "Keep the source record and all other policy settings fixed. Set only this global threshold one input-grid tick below, exactly equal to, and one tick above this application's recorded input. Recompute the complete routing and feasibility logic and read the final decision. Null means the proposed policy configuration violates the source SQL Section 3 limits or threshold ordering; it produces no decision.",
            "units": "Raw decimal ratios. Multiply by 100 for percent; signed distances multiplied by 100 are percentage points. Units refer to the source's stored precision, not the precision allowed for changing real policy parameters.",
            "scope": "Synthetic CDS policy behavior. A cutoff comparison or local sensitivity is evidence within this simulated engine; other gates and the near-threshold review screen can preserve the final outcome. The actual baseline and challenger decisions reflect their full configured policies.",
        },
        "scope": {
            "comparisons": len(comparisons),
            "unique_runs": len(result_by_run),
            "applications_per_comparison": module.N,
            "paired_applications": total_members,
            "gate_records": sum(len(g["gates"]) for g in comparisons),
        },
        "comparisons": comparisons,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("cds_checkout", type=Path)
    parser.add_argument(
        "--kit",
        type=Path,
        default=Path(__file__).resolve().parent.parent,
        help="Extracted campaign package",
    )
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument(
        "--membership-output", type=Path, help="Default: borderline_membership.json beside --output"
    )
    args = parser.parse_args()
    paths = [
        args.output.resolve(),
        (args.membership_output or args.output.with_name("borderline_membership.json")).resolve(),
    ]
    if len(set(paths)) != 2 or any(path.exists() for path in paths):
        parser.error("Specify two distinct new outputs; existing files are preserved.")
    membership, data = build(args.cds_checkout.resolve(), args.kit.resolve())
    written = []
    try:
        for path, obj in zip(paths, (data, membership), strict=True):
            path.parent.mkdir(parents=True, exist_ok=True)
            temporary = tempfile.NamedTemporaryFile(
                mode="w", encoding="utf-8", newline="\n", suffix=".tmp", dir=path.parent, delete=False
            )
            staging = Path(temporary.name)
            try:
                with temporary:
                    json.dump(obj, temporary, indent=2, ensure_ascii=False)
                    temporary.write("\n")
                os.link(staging, path)
                written.append(path)
            finally:
                staging.unlink(missing_ok=True)
    except BaseException:
        for path in written:
            path.unlink(missing_ok=True)
        raise
    print(json.dumps(data["scope"]))


if __name__ == "__main__":
    main()
