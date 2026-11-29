# Enterprise Reconciliation Reporting · Validation record

## v1.1.3 SAS transport completeness

The portable reader was tested on Linux using Python 3.12 and pyreadstat 1.3.2. The six-account fixture stores 44 bytes per observation. Its header declares six observations, which require 264 data bytes. Removing the final physical block leaves only 240. A genuine five-account export has the same file length as the damaged file and declares five observations.

| Inputs | Expected and observed with the corrected reader |
| --- | --- |
| Matching six-account CSV and intact Version 8 transport | Six stable matches |
| Same CSV and a genuine five-account transport | Five matches, A-006 only in the baseline |
| Either side ends one complete block early | Comparison stops before publishing output |
| Two intact transports with different decisions for A-006 | Six matches, one decision change from Decline to Approve |
| Both differing transports lose the last block | Comparison stops before publishing output |
| Six observation widths fit but the decoder returns five rows | Comparison stops before publishing output |

Run `python -m pip install pyreadstat==1.3.2` and `python operator/test_sas_inputs.py` from the extracted starter or complete campaign kit. Further controls cover explicit zero, older Version 8 headers without a declared count, optional long labels, Version 5, SAS7BDAT, and a final data chunk ending on or just beyond 20,000 records. [SAS transport layout, Appendix 2, printed pp. 159–160](https://documentation.sas.com/api/collections/pgmsascdc/9.4_3.5/docsets/movefile/content/movefile.pdf?locale=en)

## v1.1.2 portable report checks

Run the operator test suite from the extracted starter with the documented Python dependencies. The focused checks use two counteroffers with the same recorded reason. A-001 stays at $20,000 and A-003 drops to $16,000. The report must show the $4,000 reduction on A-003, keep the stable representative when appropriate, and avoid duplicate cards when one row serves both purposes. A separate exact-text case checks the visible distinction between an approval label and the same label ending in a space. The underlying exported values retain that final space.

To see the updated behavior on the shipped six-record example, open the Counteroffer → Counteroffer group in the sample report and inspect the amount field on A-003.

## v1.1.1 distribution checks

Open the home page and inspect A-003. Both input rows in the portable sample record a counteroffer. The Baseline amount is $20,000 and the challenger amount is $16,000. The matched-record link opens this pair in the generated report. The Pages walkthrough checks the two visible rows and the report target at phone and desktop widths.

The hosted opening loads its saved evidence from a separate versioned file. Its initial HTML contains the matched example, the run guide link and a loading message. The complete offline ZIP retains its embedded study. The ordinary release verifier checks the license in the campaign, portable and native packages against the repository license and preserves the independent hashes for the analytical exhibit.


## RC4 · Does the exhibit explain the right decision?

The release check opens the complete campaign ZIP and reads the HTML exhibit and its Markdown counterpart. Each copy must give the right answer to each question below. An archive can have a valid checksum even when its contents give the wrong answer.

| Check | What the reader should see |
| --- | --- |
| Why did ordinary counteroffer sizing fail? | The three counts belong to their stated reasons. Swapping 2,055 and 89 changes the explanation. |
| What happened to APP-00001308 in CG06? | The archived challenger declined the application. Ordinary sizing produced $8,500. The proposed $8,700 fallback fits below the $8,743.74 ceiling. A one-cent ceiling change must fail. |
| What did the two CG20 policies offer the worked applicant? | Changing eligibility alone produced $20,000. The full challenger produced $17,500. A checker must catch exchanged amounts even when both numbers still appear. |
| In which direction did CG20 offered principal move? | The sign of the portfolio movement must agree with the archived comparison. |
| Where does each worked borrower link go? | Match the visible application ID to its comparison and borrower in the explorer. Test one wrong comparison and two exchanged destinations. |

To check downloaded assets from the repository root, run `python -B release/verify_release.py ../release-assets --output ../verified-release.json` with all six downloads and their checksum file in `../release-assets`. To check just the exhibit from an extracted complete kit, run `python -B reproduction/verify_engine_quality.py .` there. The checker keeps the previous controls and exercises the eight independent audit changes in each reading format. The owner validation record includes the separate HTML-only, Markdown-only and paired-copy tests.

## RC3 · CDS decision-engine quality audit

Recomputed the rounding test on the 50,000 pinned CG06 applications and their original policy settings, and cross-checked the recorded outcomes against all 500 archived CDS shards. The original increments yielded no viable amount among the 2,219 failed cases. In 75 cases the ceiling cleared the minimum before rounding. A $100 fallback satisfied the original constraints for 65. The resulting amounts total $5,842,700.00 and imply $323,481.60 of modeled expected loss when summed before rounding. These are hypothetical amounts within the archived decision period. The comparison supplied no subsequent customer outcomes.

Two independent calculations matched the affected application IDs and dollar totals. The $100 result’s ordered-ID SHA-256 is `81da0b4290e74d88fbb33df803b492882b225ad58018280ec9efa944094f40c7`. In the worked revolving-line application APP-00001308, a one-cent boundary check accepts the $8,533.96 minimum and rejects $8,533.95. The modeled-loss limit accepts $8,743.74 and rejects $8,743.75. The $8,700 proposal lies within that interval. The CG20 eligibility-versus-amount and CG04 multiple-explanation checks use retained policy substitutions. The prior engine behavior and release-level qualifications are documented below.

[Open the engine-quality section](campaign-insights.html#engine-quality) · [Reproduce the source calculation](RUN_PROCEDURES.md#reproduce-the-cds-engine-quality-audit) · [Inspect the receipt](reproduction/audit/cds_rounding_quality.json).

## v1.1.0 corrective build for owner review

| Question | Evidence and acceptance rule |
| --- | --- |
| Could two transactions a fraction of a second apart merge? | The portable regressions exercise real SAS7BDAT and XPORT files and numeric Excel cells. Two records sharing a stable ID must produce a changed time. If that time is part of the composite key, the two sides must appear separately. Equal inputs still match. See the [portable operator guide](operator/OPERATOR.md) and its timestamp tests. |
| Can a suggested replay answer a different policy question? | The explorer checks the comparison, policy side, tested rule and original decision before suggesting an application. The browser regression opens every rendered non-CG02 suggestion, the six featured CG02 examples and the borrower routes from the PDF. A direct borrower link selects the borrower’s actual cell. |
| Can a right total hide a wrong explanation? | Both scorecard checks now compare each of the 3,751 numeric entries with independently reconstructed original membership. A balanced swap between cells and a changed label on the page each have their own negative control. The genuine CSV retained its digest. See the [recount and regression procedure](reproduction/cutoff_validation/NARRATIVE_REVIEW.md). |
| Where do the cutoff and attribution numbers come from? | The opening uses the archived 60.00% floor and the retained PostgreSQL results at 60.01% and 60.02%. For the cap count, an application qualifies if the cap by itself reproduces the exact challenger route, decision and principal. Other settings can also work for that application. Counting only cases with one minimal explanation produces a separate total. |
| How is the native SAS correction qualified? | Source checks cover the four transposes and the new output receipt. The licensed procedure includes a real input column named `_NAME_`, a second column named `COL1`, a valid producer and seven faulty completion controls. The licensed results remain open. See the [native review instructions](reproduction/native/NATIVE_SAS.md). |

The corrective handoff includes separate receipts for tests run on Linux and a checklist for the licensed SAS host. Campaign decision outputs, their portfolio bridges and the historical Power BI evidence are retained from the pinned study.

## Decision cutoff evidence

The application explorer selects matched records near three named thresholds using each policy’s own review-buffer setting. The supporting study separately examines the closest recorded values and runs controlled policy tests. Its source-level tests check the baseline and challenger separately, including the search denominator, equality at the limit, nearest recorded values and the effect of changing one rule. A separate exact-decimal read of all 500 original shards confirms the 93 in-band and 62 just-cleared application lists. PostgreSQL 16.2 independently checked 281,057 legal settings for the study’s local probes. CG02 has 15,341 original in-band records and 14 just-cleared records. Four CG02 applications appear in both sets across the named rules or policy sides. The cutoff scorecard identifies these overlaps and reconciles all 320 decision cells to 20 comparison totals and one campaign total. The dedicated guide gives the evidence and commands. [Cutoff validation and reproduction](CUTOFF_CASES.md)

**Review question.** Can an analyst enter through the enterprise reconciliation tool, reconcile two local datasets to generate a report, and trace a group finding to its records? The worked CDS showcase adds a million matched application comparisons on which to check the same operator.

## What was verified across the entire campaign?

Each of the 20 comparisons uses the same 50,000 application records on its baseline and challenger sides. The comparisons reuse applications and strategy runs. The audit compares 2,000,000 side appearances, representing 1,550,000 distinct run/application combinations across 31 runs. It pins the SQL, settings and all 500 archived data shards. Four inputs omitted from the compact showcase were recovered from the original synthetic generator, including utilization, delinquency count, major derogatory and bankruptcy indicators. Independent PostgreSQL 16.2 execution reproduced all four generated values across 50,000 applications in each of the nineteen source scenarios, or 3.8 million values, with zero discrepancies. Across all nineteen scenarios, full native regeneration covered 950,000 source observations. The eleven archived source fields and four reconstructed inputs matched in all 14,250,000 compared cells. Original-column checks also matched 2,900,000 cells from the full baseline, 266,000 cells from the nineteen original samples, and 5,800,000 cells from the owner-retained May 7 export. These three original controls overlap in application/scenario keys. The exact record is `reproduction/audit/gate_recovery_full_native.json`. Formula provenance and the reproduction procedure are in `reproduction/audit/GATE_RECOVERY.md`.

| Question | Evidence tested | Result |
| --- | --- | --- |
| Did the policy reach the recorded decision and amount? | Re-run each endpoint from the application and applicable settings. Check its final decision, routing path, resolution source and amount. | All 2,000,000 comparison-side appearances agree. The source outcome was held back for comparison. |
| What does each of the three reason slots mean? | Reapply the SQL’s reason eligibility tests and fixed ranking to the reconstructed route. Compare the first three eligible codes to the archived slots, keeping the reasons below third available for inspection in the residual cases. | All 6,000,000 compared slots agree. The verifier rejects a swapped primary/secondary and a dropped tertiary on controlled records. |
| Do the other dollar and ratio fields follow from that decision? | Recalculate approved expected loss, payment proxy and payment-to-income ratio using the verified decision, approved principal and original application measures. | All 6,000,000 derived values match within published numeric tolerances. Four corruption controls were detected. |
| Can the evidence travel with the application? | Compare the optional explanation export with every row of the original 40-column paired record. Reconcile its 11 added source measurements and the three policy fields. | All 1,000,000 pairs agree. The run guide includes a CG02 command and instructions for a particular application or all pairs. |

A separate direct recount of all ten business fields in the million-row paired export produced four mutually exclusive outcomes.

| Observed change | Paired applications |
| --- | ---: |
| Final decision changed | 104,492 |
| Same final decision, different principal | 132,047 |
| Same final decision and principal, different reason or handling | 50,530 |
| All ten reported fields stayed the same | 712,931 |

The 50,530 same-decision, same-amount cases occur in 19 comparisons. Among them, 12,564 changed primary reason, 29,783 secondary reason and 45,875 tertiary reason. The route changed for 6,757, and its recorded resolution source changed for 6,317. A record can appear in several field counts. This group had no differences in approved expected loss, monthly payment proxy or payment-to-income ratio. Exact decimal checks also ruled out formatting-only differences in the numeric ledger columns.

For all 50,530 residual cases, the verifier held the original application fixed and tried every combination of the changed policy families in that pair. It required the challenger’s exact route, amount and **all three** ranked reasons. One family was the unique minimal explanation for 48,089 records. A unique combination of multiple families was required for 2,369. Another 72 had alternative sufficient combinations. Each listed combination is minimal under removal of any subset. These are model comparisons within the chosen policy families. The verifier keeps all alternatives for a case.

**A reason can drop out of the displayed list and still apply.** In CG02, APP-00000636 kept a $220,000 counteroffer. Its modeled default risk stayed at 17.2976%. The counteroffer risk band changed from above 8% through 16% to above 10% through 20%. Elevated risk now ranked third behind affordability and expected loss. Multiple constraints remained eligible and moved from third to fourth. Both policies used the same ranking order. Recomputing the eligible reason list explains the changed display. Substituting the modeled default-risk limits alone reproduced the challenger’s route, amount and displayed reasons for this record.

For the source-based checks below, obtain the pinned CDS checkout described in START_HERE.md. Use the extracted full kit with Python 3.10 or newer. Install NumPy in that Python for the policy and reason checks. A PowerShell example is `py -3.12 -m pip install numpy`. The end-to-end browser checks also require Playwright and Chromium. The separate all-application JavaScript walkthrough uses Node.js. Use a fresh results directory. The residual and explanation-export verifiers take the original, unextended 40-column paired export generated by `export_applications.py --all-pairs`.

```powershell
py -3.12 reproduction/verify_all_policy_drivers.py ../cds-source --output ../campaign-results/all_policy_drivers.json
py -3.12 reproduction/verify_offer_economics.py ../cds-source --output ../campaign-results/offer_economics.json
py -3.12 reproduction/verify_residual_reasons.py ../cds-source --paired-csv ../campaign-results/all-pairs.csv --output ../campaign-results/residual_policy.json
py -3.12 reproduction/verify_policy_export.py ../cds-source ../campaign-results/all-pairs.csv --output ../campaign-results/policy_export_validation.json
py -3.12 reproduction/verify_driver_coverage.py . --chromium PATH_TO_CHROMIUM --output ../campaign-results/driver_coverage_validation.json
```

A second implementation ran the original PostgreSQL policy SQL on a stratified sample. PostgreSQL 16.2 executed 35,728 policy substitutions on 2,246 applications spanning all twenty comparisons, all 148 observed changed-route pairs measured by group and 268 changed explanation classes. The sample includes all 1,410 CG02 counteroffer-to-approval cases. All 980 native predicates checked for retained routes and all sampled endpoints and attributions agreed. A controlled swap of two CG02 rule labels within one decision group preserved its totals and was detected at the application level. Reproduction and the detailed source stages are in `reproduction/audit/check_postgres_policy_labels.py` and `reproduction/audit/native_policy_label_validation.json`. This check uses the original CDS PostgreSQL policy code. The SAS reconciliation macro has the distinct qualification status reported below.

Offline Chromium exercised all twenty portfolios, 320 decision cells, including 147 empty ones, and the million application lookups. The browser verifier also drives ordinary record searches across populated groups and compares displayed results against the archived evidence. See `reproduction/driver_coverage_validation.json` in the complete kit for the final walkthrough counts.

The archived conditional-sizing check below answers a narrower question about the feasible amount once an application entered that step. It also tests which combinations of offer settings were sufficient. Of 369,445 pairs that reached the sizing test on both sides, 139,118 changed its amount or outcome. The browser calculation and independent Python calculation agreed on the grouped attributions for all 139,118. The independent all-application JavaScript check exercised every one of the million explanations across the campaign.

## Did identical guardrail totals conceal different applications?

CG16 tested guardrails on the unsecured-severity scenario (M1-18). CG17 tested the same strategy family on the broad loss-severity scenario (M1-19). Joining the 50,000 shared application IDs showed that 1,290 had different starting decisions across scenarios. Of those, 1,281 differed in whether they received any offer. For every ID, the same policy comparison nevertheless produced the same direction of offer change, change in offered principal to the cent, decision transition when a decision moved, and set of changed business fields. The verifier rebuilds those four measures directly from both sides of the original 40-column ledger and hashes each ordered 50,000-record effect vector. An application can start and end in a different state across scenarios while experiencing the same intervention effect on these measures.

The receipt is `reproduction/audit/guardrail_id_comparison.json`. To reproduce it from the extracted kit, run `py -3.12 reproduction/audit/verify_guardrail_ids.py ../campaign-results/all-pairs.csv --output ../campaign-results/guardrail_id_comparison.json`. The source must be the original full-width paired export.

## What explains the change in CG02?

The independent check kept each of the 50,000 applications fixed and applied the two versions of the policy to its original inputs. It reproduced all 100,000 full-request approval flags with zero discrepancies, including 10,695 baseline approvals and 13,692 growth-policy approvals. It also reproduced the original amounts for all 1,410 counteroffers that became full approvals. These are simulated decisions. The study ends at the offer.

The old policy cited risk for 989 of those 1,410 counteroffers, the product limit for 398 and affordability for 23. A separate measurement found that 1,040 of the 1,410 had an unchanged modeled risk above 8% and at or below 10%. The 989 count describes the system’s recorded primary reason. The 1,040 count describes where applicants’ risk estimates actually fell. To find out whether the risk label told the whole story, the verifier applied combinations of the new limits and tested each original request under the design’s review rules.

| Smallest change that permitted full approval among 989 previously risk-labeled counteroffers | Applications |
| --- | ---: |
| Raise the risk ceiling from 8% to 10% | 779 |
| Raise the risk ceiling and the debt-to-income ceiling from 43% to 46% | 180 |
| Raise the risk ceiling and the product’s amount limit | 28 |
| Raise all three | 2 |

The four groups account for every risk-labeled move. For 210 of them, the risk adjustment needed at least one other policy change. For APP-00000011, the estimated default risk of 9.2388% exceeded the old ceiling and qualified for the new one. Under the old policy the tested offer rounded down to a $500 increment, giving $40,000. The new policy approved the full $40,245.87 request. See `reproduction/cg02_drivers.json` for the full 1,410-application breakdown, strategy settings, source hashes, and exact source locations.

## How far does that evidence extend?

The broader check pinned the CDS manifest, parameter snapshot and SQL and verified 500 underlying data shards. It reconciled 1,000,000 paired application comparisons across twenty policy comparisons and all 320 decision-group cells, of which 173 were populated. Threshold counts test an unchanged input against two policies. One application may cross multiple boundaries. When the archive showed an application entering counteroffer sizing, the checker separately calculated the resulting decision and amount. All 424,759 baseline-side and 402,280 challenger-side occurrences agreed with the recorded results. Those occurrences can include the same application in multiple comparisons. Entry into the sizing step comes from the archived route. Independently proving full-request approval in CG02 and testing a recorded sizing route elsewhere are distinct claims.

Run from the extracted full kit with Python 3.10 or newer. Use the CDS checkout at `ebd2b8e57f26d5ecc879690c1f513e347ce013dc` described in START_HERE.md. Choose a new results directory and retain the packaged evidence for comparison.

```powershell
if (Test-Path ../policy-replay) { throw "Choose a fresh results directory" }
New-Item -ItemType Directory -Path ../policy-replay/reproduction/audit -Force | Out-Null
Copy-Item ./campaign.json ../policy-replay/campaign.json
py -3.12 reproduction/verify_cg02_drivers.py ../cds-source --output ../policy-replay/cg02_drivers.json
if ($LASTEXITCODE -ne 0) { throw "CG02 check failed" }
py -3.12 reproduction/audit/build_policy_mechanisms.py ../cds-source --kit ../policy-replay
if ($LASTEXITCODE -ne 0) { throw "Campaign policy check failed" }
@'
import json
from pathlib import Path

replay = Path("../policy-replay")
evidence = {
    "reproduction/cg02_drivers.json": "cg02_drivers.json",
    "policy_mechanisms.json": "policy_mechanisms.json",
    "reproduction/audit/policy_mechanisms_validation.json": "reproduction/audit/policy_mechanisms_validation.json",
}
for kept, generated in evidence.items():
    expected = json.loads(Path(kept).read_text(encoding="utf-8"))
    actual = json.loads((replay / generated).read_text(encoding="utf-8"))
    if actual != expected:
        raise SystemExit(f"Policy evidence differs: {generated}")
    print(f"Matched {generated}")
'@ | py -3.12 -
if ($LASTEXITCODE -ne 0) { throw "Policy evidence differed" }
```

## Native SAS and portable SAS evidence

Andrew reports personally running reconciliation on SAS datasets. The original SAS source at `a6f8c2dfeefe24b0489094b5e619fc48fdf7b272` declares `dA`, `dB`, `keys`, `outlib` and `check_keys_unique`. Its UAT creates WORK.A and WORK.B, calls the macro with the two-key `loan_id customer_id` and inspects WORK.RECON_FINAL_REPORT. The first guide example uses those parameters. In its two-row fixture, loan 101’s balance changes from 100 to 125 and loan 102’s balance stays at 200. These are the fixture’s expected results. The native example was source-checked. Licensed execution of a repaired macro remains open.

The independently exercised Python route reads SAS files into the portable comparison engine. Eight SAS reader tests passed. The guide’s PowerShell examples for CSV/CSV, Excel/SQLite and SAS transport/CSV returned identical matched keys and seven changed field cells. The workbook and database examples verified the selected worksheet and table. The SAS case verified the internal member name. The guide’s menu and copy controls worked in offline Chromium at 320, 390 and 1,440 pixels. The walkthrough used PowerShell on Linux.

Reproduce the guide checks with `python reproduction/verify_format_guide.py --kit . --shell pwsh --sas-source PATH_TO_PINNED_RECONCILIATION_CHECKOUT`. Set `--chromium` to the Chromium executable if necessary. Install the two optional readers listed in the run guide and Playwright for this walkthrough. See `reproduction/format_guide_checks.json` for the measured results.

## Format validation

The baseline and challenger can use different supported sources. The mixed-source fixture puts the original baseline in the **Applications** worksheet of an Excel workbook and the challenger in the **decisions** table of a local SQLite database. The same configuration also reads the original pair of CSVs. The Excel-to-SQLite run should produce identical business results with different source provenance. Confirm the selected worksheet, table and source formats in the run receipt.

From the extracted complete kit, install the Excel dependency described in RUN_PROCEDURES.md, use a fresh result directory, and run:

```powershell
py -3.12 operator/reconcile.py --baseline operator/example/baseline.xlsx --baseline-sheet Applications --challenger operator/example/challenger.sqlite --challenger-table decisions --config operator/example/config.json --output ../mixed-example
py -3.12 reproduction/verify_input_formats.py . --output ../format-validation.json
```

Across the 16 ordered combinations of CSV, TSV, Excel and SQLite inputs, all row and field differences and the five decision-group downloads matched the reference results. The verifier rejected ten malformed or ambiguous inputs. It checked dates, preservation of leading zeroes in text IDs, and a committed SQLite write-ahead-log change. The database and its committed log retained their original bytes. The independent results are in **reproduction/input_format_validation.json**.

**SAS files.** The optional Python reader uses pyreadstat 1.3.2 to open local SAS7BDAT datasets and single-member classic XPORT v5 or XPORT v8 files. Validation fixtures include a SAS-created native dataset and v5 transport with equivalent records, plus a v8 transport of the six-row decision sample. The reader exposes stored values and preserves recognized date/time representations. Multi-member transport containers are rejected. See **operator/sas_validation.json** for the measured checks. This covers direct file input through the Python starter. Licensed native SAS execution of the original macro remains a separate qualification.

**CG02 at portfolio scale.** A baseline Excel worksheet and a challenger SQLite table matched all 50,000 original application pairs. The cross-format run reproduced 6,884 decision changes and 19,098 applications with any changed field. All 16 decision-cell counts, 160 field-by-cell counts and principal totals in each populated cell matched the archived reference. The benchmark preserved IDs and high-precision ratios as text and stored proposed principal as a number. See **reproduction/cg02_mixed_sources.json**. After regenerating the wide campaign CSV, use `py -3.12 reproduction/verify_cg02_mixed_sources.py ../group-results/all-pairs.csv --output ../cg02-mixed.json` to repeat it.

The full-campaign counts below were independently established using the historical CSV export. Separate format checks establish equivalence when reading different representations of the same datasets. For the earlier SAS macro’s source interface and native execution boundary, see [the original input contract](INPUT_SCOPE.md).

## Original CSV sample and regression checks

The starter includes two synthetic CSVs, a field map and an executable test suite. The example has six records on each side. Five keys match. One appears only in the baseline and one only in the challenger. Among the five matched records, two change decision, one preserves the decision while changing a business field, and two retain all compared business values. Verify these counts before running a new pair of files. RUN_PROCEDURES.md describes the keys, numeric and text comparison, nonmatching rows and output grain.

The packaged command produced `completed_with_unmatched`. Its application file contains seven unique keys across the inputs. Its decision-group output contains the five observed transitions among five matches, and its field-detail file contains seven individual field differences. The generated report, report.html, presents the operator's own results locally.

```powershell
New-Item -ItemType Directory -Force ../group-results | Out-Null
py -3.12 operator/reconcile.py --baseline operator/example/baseline.csv --challenger operator/example/challenger.csv --config operator/example/config.json --output ../fresh-example
py -3.12 operator/test_reconcile.py --receipt ../group-results/operator-fixtures.json
```


The fifteen operator test methods passed. They cover composite keys and renamed headers, duplicate or blank keys, null versus zero, exact large decimal values, unmatched and header-only files, malformed inputs, quoted or multiline values, report escaping, group-to-member links and ties. Existing output and concurrent output reservation tests confirm that a failed new run preserves previous results. See `operator/validation.json` for the named cases.

### Archived data through the general-purpose operator

The verifier formed an ordinary baseline CSV and challenger CSV for each CDS policy pair. It supplied only the match key, the original ten outcome columns and the run identifier. The run ID was explicitly excluded. It ran the general-purpose comparator separately for every pair and checked its outputs against the independently validated campaign reference.

All twenty local report runs completed. Across 1,000,000 matched observations, all 320 decision-cell counts agreed. In each of the 173 populated cells, the count changed on any field, the count changed on the amount field, and each side's total proposed principal also agreed. Per-pair totals reconciled for input rows, matched and one-sided records, changed decisions, changes to other fields and entirely stable rows. See `reproduction/operator_campaign_check.json`.

The local tool also wrote field-level differences in each of the twenty campaign runs. Counting those rows by baseline decision, challenger decision and field reproduced all 3,200 field totals, including zeroes. See **reproduction/operator_campaign_check.json**.

After regenerating the full paired CSV in the “Reproduce the decision groups” section below, rerun all twenty comparisons. Add `--group CG02` for the shorter opening-case check. Choose a new receipt filename each time.

```powershell
py -3.12 reproduction/verify_operator_campaign.py ../group-results/all-pairs.csv --output ../group-results/operator_campaign_check.json
```

## Archived campaign control totals

The saved CDS source is pinned to `ebd2b8e57f26d5ecc879690c1f513e347ce013dc`. Retail credit decisions and all applications in the campaign are synthetic. The campaign-wide totals below count application–comparison observations. The same application can appear in several comparisons.

| Check | Result | Evidence inside the complete kit |
| --- | ---: | --- |
| Archived run totals and run/product/score-band controls | 39 runs and 975 control rows reconciled | `reproduction/independent/receipt.json` |
| Reviewed comparisons and paired application observations | 20 × 50,000 = 1,000,000 | `campaign.json`, `reproduction/independent/explorer-checks.json` |
| Reconstructed transition indexes and application-level change flags | 1,000,000 transitions and 10,000,000 comparisons of individual field flags | `reproduction/independent/index-checks.json` |
| Recorded primary-reason combinations and exact portfolio principal movements | 313 distinct comparison/reason combinations and 20 dollar reconciliations | `reproduction/audit/audit_story_checks.json` and `reproduction/audit/story_totals_checks.json` |
| CG06 independent routing test | 2,219 predicted moves occurred, 47,781 stayed as expected. Zero missed, unexpected or misdirected decisions | `cg06_rule_check.json`, `cg06_application_traces.json` |
| CG06 deliberate two-record swap | One missed and one unexpected decision detected even though the totals and entire decision matrix matched | `reproduction/audit/cg06_controls.json` |
| CG18 independent sizing after recorded referral | 21,286 baseline and 23,243 challenger sizing checks agreed on the disposition and amount | `cg18_rule_check.json`. One application may be evaluated on both sides. The recorded referral determines inclusion. |

## Decision-group acceptance

The independent CDS group check reads the wide paired CSV export as a separate input and joins the archived source profiles for product. For each ordered decision pair it checks the population, denominators, baseline and challenger exposure, fields that changed, concentration, and whether the representative belongs to the recorded reason pattern. It covers the full four-by-four space, including cells with no matched members. It also verifies stable-decision cells where an offer amount changed.

The independent replay checked **320 cells** across one million matched application comparisons. The 173 populated cells included all 80 same-decision cells. The other 147 were empty. All 3,200 cell-by-field counts reconciled. The checks covered 721 cell-specific primary-reason patterns and example IDs, and verified all 320 rows of the downloadable decision-group CSV. The validation code also rejected 7 deliberately altered summaries, including a wrong denominator, a changed-amount error on a diagonal and a fictitious application in an empty cell. The complete receipt is `reproduction/audit/decision_group_validation.json`.

| CG02 example | Reconciled result |
| --- | --- |
| Counteroffer to manual review | 1,476 of 19,067 original counteroffers, or 7.74%. The same 1,476 account for 2.95% of 50,000 matched applications. They carried $81,625,000 in baseline offers and zero offered principal on the challenger side. |
| Leading recorded reason in that cell | 561 of 1,476 moved from a counteroffer citing the product limit to a manual review citing a borderline profile. APP-00000034 is a member of that group. Across all 1,476, the challenger recorded borderline profile for 1,021 and debt-to-income for 455. |
| Product concentration in that cell | 520 revolving lines make up 35.23% of the 1,476. Those same 520 are 9.94% of the 5,231 original revolving-line counteroffers. |
| Counteroffer under both policies | 16,181 applications. 9,527 changed on at least one tracked field. Offer amounts increased for 8,808, stayed the same for 7,373 and decreased for zero. Total offered principal rose by $65,916,500 within this cell. |
| Approval to decline | Zero applications. Both sides have zero aggregate exposure in this group. There is no contributing ID or observed primary-reason pattern. |

A descriptive reason pair records the two engine outputs. A count of applicants citing a product limit, for example, cannot establish on its own which mathematical constraint set the offered amount. The distinct CG06 and CG18 policy checks above provide stronger evidence only within their tested scope.

## Reproduce the decision groups

Use the pinned CDS checkout and the full paired export described in START_HERE.md. The original export is 624,794,681 bytes. It is regenerated locally. The smaller decision-group scorecard is included in the complete kit. Run from the root of the extracted kit in PowerShell, using fresh destinations for new results.

```powershell
New-Item -ItemType Directory -Force ../group-results | Out-Null
py -3.12 reproduction/verify_package.py .
py -3.12 export_applications.py ../cds-source --all-pairs --output ../group-results/all-pairs.csv
py -3.12 reproduction/decision_groups/build_decision_groups.py ../cds-source --phrases reason_phrases.json --json ../group-results/decision_groups.json --csv ../group-results/Decision_Group_Scorecard.csv
py -3.12 reproduction/audit/verify_decision_groups.py ../group-results/decision_groups.json ../group-results/all-pairs.csv ../cds-source --output ../group-results/decision_group_validation.json
```

## Visitor walkthrough

**Tool identity acceptance path.** Open index.html at desktop and phone width. Verify that the opening identifies the Enterprise reconciliation tool and offers Run your own reconciliation before the CDS showcase. Follow that action to the setup and starter download. Open the sample report to inspect results using the sample inputs. Then enter the separate CDS section and verify CG02 is selected. Verify that the headline describes datasets and that the first worked run in the guide compares two native SAS tables. The reader can also find the Excel worksheet and SQLite table example. A direct link to a different comparison or application must still open its intended case.

The campaign walkthrough at 320, 390, 768 and 1,440 pixels opened CG02 as the first comparison inside the CDS showcase and verified the run-guide action. The visitor tests opened case evidence, exercised the empty-cell reload and checked keyboard navigation in both the full and detached campaign pages. In the full kit, selecting the screenshot cell filters the application list to 1,476. The desktop walkthrough opened all 320 cells. The retained browser receipt records each viewport in `reproduction/visitor-checks.json`. Reproduction requires Python's Playwright package and its Chromium installation in addition to the core operator's requirements.

## Environment and limitations

The archived campaign and independent Python checks use pinned files and the retained PostgreSQL control totals. Local browser checks use Chromium on Linux and emulate narrow and wide viewports. The project guide was checked offline at 320, 390, 768 and 1,440 pixels, including keyboard operation of its Contents menu and local document links. Native Windows browser use, Power BI Desktop refresh and licensed SAS execution are separate qualification steps. No results here represent actual credit offers, policy compliance in a financial institution or a live servicing audit.
