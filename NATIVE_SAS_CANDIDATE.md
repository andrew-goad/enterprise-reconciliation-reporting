# Reconcile two SAS datasets

**Independent review candidate.** This is the native Base SAS entry point. The CDS campaign is a separate, frozen demonstration. Its stored portfolio results do not qualify this SAS source. A fresh licensed SAS run is still required before the owner can release the native changes.

## Choose the comparison

Give each side one row per business key. For a strategy comparison, keep the same application identifier on both sides and exclude run-specific identifiers from the reported fields. For version control, decide whether a changed version or run identifier is itself a useful difference. For multi-row accounts, use the additional key that identifies the intended record on both sides.

The inputs are existing SAS datasets in an assigned library. Input references use ordinary V7 SAS names. Keys can mix numeric and character columns, with identical SAS types and storage lengths across inputs. A named configuration must exist. Case and leading-space normalization are optional for character **values**. Keys must already represent the same business identity, including case and leading spaces.

## Install and run

1. Use your organization's licensed Base SAS 9.4 installation or a SAS Enterprise Guide connection to a SAS 9.4 server. The server needs read access to both inputs, temporary WORK storage, and write access to the output library and any CSV folder. Enterprise Guide uses server paths.
2. Extract the repository or native review kit. Start a new SAS session. Run the acceptance program from the extracted repository root before reviewing new results.
3. In PowerShell, use your installation's executable path. Run this from the root alongside the `src` and `tests` directories.

```powershell
$sas = 'C:\Program Files\SASHome\SASFoundation\9.4\sas.exe'
& $sas -sysin 'tests/native_candidate_acceptance.sas' -log 'native_candidate.log' -noterminal
if ($LASTEXITCODE -ne 0) { throw "SAS exited with code $LASTEXITCODE" }
if (Select-String -Path 'native_candidate.log' -Pattern '^ERROR[ :0-9-]') { throw 'Review the SAS errors.' }
if (!(Select-String -Path 'native_candidate.log' -Pattern '^NOTE: NATIVE CANDIDATE FIXTURE PASSED\.$')) {
    throw 'The acceptance fixture did not report success.'
}
```

On a licensed Linux host, use `sas -sysin tests/native_candidate_acceptance.sas -log native_candidate.log -noterminal`. Inspect process exit, errors and the same success marker. Enterprise Guide users can set the server working directory to the extraction before submitting the entire fixture in a new session. Expected rejection tests use warnings and verify that the preceding run survives.

4. Mount the actual data and choose an **empty, dedicated output directory**. Use a new CSV directory for each audited export. Substitute paths and key names in this example. Run one writer per output library.

```sas
libname baseline '/server/inputs/baseline';
libname test     '/server/inputs/challenger';
libname review   '/server/output/run_001';
%include 'src/enterprise_reconciliation_diagnostic.sas';
%DATASET_RECONCILIATION_REPORT(
  dA=baseline.applications, dB=test.applications,
  keys=application_id, outlib=review, export_csv=NO
);
%put NOTE: status=&DRR_STATUS receipt=&DRR_RUN_ID message=&DRR_MESSAGE;
```

5. Read `RECON_RUN_METADATA` first. A successful run has `DRR_STATUS=SUCCESS` and a matching `DRR_RUN_ID`. Review schema-only changes in `RECON_VARS_ONLY_IN_ONE`. Review `RECON_TYPE_FORMAT_DIFFS`, one-sided keys and `RECON_FINAL_REPORT` alongside `RECON_FINAL_SUMMARY_BY_VARIABLE`. A run can lose a field while recording zero changed matched cells. To restore the full source string behind a shortened label, join `RECON_CHAR_LONG_VALUES` on the keys and item.
6. To deliver CSVs, set `export_csv=YES,csv_dir='/server/output/run_001/csv'` after creating that folder. The four CSVs contain final detail and three summaries. The SAS receipt states `FULL` or `SAMPLE` for detail. Full summaries always cover the complete comparison. Archive the receipt, `RECON_EFFECTIVE_POLICY`, schema results, outputs and SAS log together.

## Parameters and interpretation

| Setting | Effect |
|---|---|
| `dA`, `dB`, `keys`, `outlib` | Baseline, comparison, space-separated business keys and assigned output libref. Inputs and policy cannot occupy a reserved `RECON_` output name in that library. |
| `var_config` | Optional SAS policy dataset, one row per source field. Character columns are `VAR_NAME`, `CLASS_OVERRIDE`, `CHAR_TRIM`, `CHAR_UPPER`, `EXCLUDE_FROM_REPORT`. Numeric columns are `NUM_TOL`, `DATE_TOL_DAYS`, `TIME_TOL_SECS`, `DATETIME_TOL_SECS`, `DELTA_PCT_TOL`. All ten columns are required when specified. Use SAS missing values for unused settings. `COMMENT` can document the business reason. The acceptance program creates a complete example. |
| `CLASS_OVERRIDE` | `NUMERIC`, `DATE`, `TIME`, `DATETIME`, `CHAR` or blank. Date differences use days. Time and datetime differences use seconds. Specify the class to apply its time-specific tolerance. |
| Numeric tolerances | Default is exact inequality on stored SAS numbers. With two supplied thresholds, both the absolute difference and the relative difference must exceed their limits. Relative denominator is the larger absolute amount. Enter `.004` for 0.4%. Missing vs. present is always different, as are distinct SAS special missing codes. |
| `respect_exclusions_tests12` | `YES` applies configured exclusions to field presence, schema, value comparisons and the by-variable summary. Comparisons still use the full business key. |
| `add_numeric_deltas`, `value_len_max`, `longvals_enable` | Add absolute/relative deltas when both values are present. Display up to 1–200 bytes of character values. `longvals_enable=YES` retains full source strings for changed text exceeding the display cap. |
| `add_wide_view`, `wide_max_items`, `wide_rank_metric` | Optional paired A_/B_ columns, default maximum 10 fields. Select `DIFF_RATE` or `N_KEYS_DIFFER`, breaking ties by variable name. `RECON_WIDE_COLUMNS` maps long names to legal paired column names. Conflicting wide names can be avoided with `add_wide_view=NO`. |
| `check_keys_unique`, `keys_only_method` | The historical uniqueness keyword remains accepted. Valid comparison always requires complete, unique keys on each side. Missing or duplicate input rejects the run even with `check_keys_unique=NO`. Key comparison uses `MERGE`. |
| `csv_auto_guard`, `csv_max_rows`, `csv_sample_on_guard`, `csv_sample_include_typefmt` | By default the detail cap is 1,000,000 rows. When exceeded, sample detail only. Disabling samples while retaining the cap rejects that export. `csv_sample_include_typefmt=YES` prioritizes schema findings within the cap. `csv_auto_guard=NO` requests full detail. |

A variable's difference rate counts matched keys with a changed value divided by all compared matched keys. With zero matches, the rate is missing. Fields present on only one side and fields of incompatible SAS types use the schema outputs. `RECON_FINAL_SUMMARY_BY_KEY` lists keys present in exception detail. The report records where values changed. A business explanation needs independently recorded policy or decision evidence.

## Source change log and validation

| Finding in original source | Candidate change | Native acceptance evidence requested |
|---|---|---|
| A payload named `_NAME_` could hide a real change | RC2 sets `PREFIX=COL` on both numeric and both character stacks. `NAME=NAME` keeps the compared field’s name, and the value occupies `COL1`. The wide report keeps `A_` and `B_`. | An amount changing from 100 to missing and a text change remain visible with a one-sided `_NAME_`. A second fixture compares shared `_NAME_` and `COL1` payloads and verifies each before/after value. |
| A sampled CSV was checked only through its generating summaries | RC2 reopens the actual one-row detail CSV before the next run and matches its cell to full detail. | Check one filed row, four changed cells, ten matched keys and the sample receipt. |
| Missing macro exit label and one-level output names | Added a macro exit target, isolated staging library, valid two-level member names and an installed receipt check. | Compile in a fresh session and inspect both default WORK and a separate physical output library. |
| Ambiguous grain or bad field policy could enter a join | Validate input identity, every key, storage compatibility, uniqueness, completeness, policy columns, types, values and duplicates before publishing. | Composite-key positive control and invalid-input retries preserving the prior receipt and amount. |
| Numeric missing transitions disappeared and a size-dependent epsilon relaxed an exact rule | Compare missing codes directly, then apply configured thresholds to known numbers. | Missing ↔ present, special codes, 100-billion amount with a small true change. |
| Character differences after byte 200 could disappear | Compare the full source string, shorten only the display and retain a long-text evidence table when enabled. | Change beyond byte 200, inspect the full sidecar. |
| Wide output overwrote one side and retained stale rows | Use paired names, cap/rank fields deterministically, refresh optional tables on each success. | Read 100 and 125 from one matched row; rerun with no changes and wide disabled. |
| Variable rates used exception or sample keys | Calculate from matched full inputs and refresh all summaries independently of display/export settings. | Ten eligible pairs, three changed amounts and one changed note, even with a one-row detail CSV. |
| Fixed WORK scratch tables and field-config mistakes could contaminate reruns | Use a private temporary library, validate settings and snapshot effective policy and row counts, publish receipt last. | Rejected follow-ups preserve the prior successful decision; honest CSV scope; zero matches means missing rate. |
| Schema drift and advertised options lacked coverage | Compare length with type/format, trace actual sidecar/delta/wide settings, surface schema-only changes separately. | Inspect outputs and broaden native operator tests with production-like schemas before sign-off. |

The naming rule matters even when the source field is absent from the transpose's `VAR` list. SAS documents when an input `_NAME_` supplies the generated names and when `NAME=` renames the source-variable identifier. [SAS PROC TRANSPOSE results](https://support.sas.com/documentation/cdl/en/proc/61895/HTML/default/a000063675.htm)

The historical macro under `historical/native-v1/` preserves the original executable statements. Its author header omits personal contact information. Its original repository UAT includes deliberate duplicate keys and historical expected values. Use `tests/native_candidate_acceptance.sas` for this candidate. Running `python tests/verify_native_candidate_source.py` reproduces the static evidence in `validation/native_candidate_source.json`. It checks source structure and identity only. No SAS interpreter, licensed compile, native performance benchmark, operating-system interruption test or production dataset was available for this build.

**Qualification boundary.** Save the SAS version, host encoding, exact source checksum, complete batch log and a copy of the resulting receipts. Exercise real character encodings and large scratch volumes for the intended workload. Native file publication is sequential. Input validation failures happen before publishing, but an operating-system error during final table or CSV writes can leave a partial destination. Discard that run directory and rerun from the original inputs. A prior installed receipt alone cannot certify a failed attempt.
