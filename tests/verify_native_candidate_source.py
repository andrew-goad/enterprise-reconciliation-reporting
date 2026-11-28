"""Recheck static candidate structure. Execute the SAS harness for behavioral acceptance."""
from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path


def main() -> None:
    root = Path(__file__).resolve().parents[1]
    src = root / "src" / "enterprise_reconciliation_diagnostic.sas"
    original = root / "historical" / "native-v1" / src.name
    harness = root / "tests" / "native_candidate_acceptance.sas"
    historical_digest = "4c9609de066e40835c08d27b7e1e179477b422218ae0ef4c2f481ee5665c5f6f"
    code = re.sub(r"/\*.*?\*/", "", src.read_text(), flags=re.S).lower()
    spec = harness.read_text().lower()
    labels = set(re.findall(r"^\s*%(\w+):", code, re.M))
    gotos = set(re.findall(r"%goto\s+(\w+)", code))
    outputs = sorted(set(re.findall(r"\b(recon_[a-z][a-z0-9_]+)", code)))
    ordinary = re.findall(r"proc transpose data=&_stage\.\._([ab]_(?:num|char))_keep[^;]*;", code)
    fixed = re.findall(r"proc transpose data=&_stage\.\._([ab]_(?:num|char))_keep\s+"
                       r"out=&_stage\.\._\1_long\s+name=name\s+prefix=col;", code)
    checks = {
        "pinned_source_sha256": hashlib.sha256(original.read_bytes()).hexdigest() == historical_digest,
        "public_entry_point": "%macro dataset_reconciliation_report(" in code,
        "all_macro_gotos_have_targets": bool(gotos) and gotos <= labels,
        "macro_blocks_balance": len(re.findall(r"%do\b", code)) == len(re.findall(r"%end\b", code)),
        "no_raw_single_dot_output_expansion": re.search(r"&(outlib|_stage)\.recon_", code) is None,
        "all_static_output_members_at_most_32": bool(outputs) and max(map(len, outputs)) <= 32,
        "stage_then_publish": code.index("create table &_stage..recon_final_summary_by_variable") < code.index("proc copy in=&_stage out=&outlib"),
        "receipt_read_before_success": code.index('from &outlib..recon_run_metadata where run_id="&_runtoken"') < code.index("%let drr_status=success;"),
        "private_scratch": "dcreate(drr_&_uuid" in code and "work._" not in code,
        "physical_alias_check": "pathname(attrc(ds,'lib'))" in code and "attrc(ds,'mem')" in code,
        "explicit_missing_comparison": code.index("if missing(valuea) or missing(valueb)") < code.index("_absdiff=abs(valuea-valueb)"),
        "full_char_comparison_precedes_display": code.index("if _a ne _b then do;") < code.index("valuea_c=substrn(raw_a"),
        "full_denominator_from_both_keys": "if ina and inb;" in code and "as n_matched_keys" in code,
        "all_four_value_stacks_have_explicit_col_prefix": len(fixed) == len(ordinary) == 4
            and set(fixed) == {"a_num", "b_num", "a_char", "b_char"},
        "licensed_fixture_checks_name_payload_and_schema": all(label in spec for label in (
            "one-sided _name_ schema", "one-sided _name_ preserves known-to-missing amount",
            "one-sided _name_ preserves character change", "common _name_ retained as payload",
            "common _name_ preserves numeric change", "common _name_ preserves character change",
            "real col1 retained as payload")),
        "licensed_fixture_reopens_filed_sample": "proc import datafile=" in spec
            and "filed detail identifies a genuine reported cell" in spec,
        "paired_wide_prefixes": "prefix=a_" in code and "prefix=b_" in code,
        "unique_policy_and_key_guards": "count(*)-count(distinct upcase_name)" in code and "nodupkey dupout=" in code,
        "fresh_default_lib_and_dedicated_lib_in_harness": "da=work.a,db=work.b,keys=loan_id customer_id" in spec and "outlib=errqa" in spec,
        "native_failure_exit_and_pass_marker": "%abort return 12;" in spec and "native candidate fixture passed." in spec,
    }
    record = {
        "kind": "source structure only; SAS was not executed",
        "historical_sha256": historical_digest,
        "candidate_sha256": hashlib.sha256(src.read_bytes()).hexdigest(),
        "fixture_sha256": hashlib.sha256(harness.read_bytes()).hexdigest(),
        "checks": checks,
        "pass": all(checks.values()),
    }
    print(json.dumps(record, indent=2))
    if not record["pass"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
