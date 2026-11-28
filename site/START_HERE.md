# Enterprise reconciliation tool

**Open [index.html](index.html) to start.** The tool reconciles two datasets on a shared key. For example, compare an Excel worksheet with a SQLite table. Choose each source, its decision column and the business fields, then follow a finding from the matched population to an individual record.

- **[Compare two SAS library members](run-your-own.html#native-sas).** Download the [native SAS review kit](native-sas-review.zip) and open START_NATIVE_REVIEW.md. Review the balance-change example and qualify the proposed corrections in licensed SAS 9.4. A native execution log is pending.
- **[Run your own reconciliation](run-your-own.html).** Download the starter, try the included examples and map your own columns. The mixed-source example pairs an Excel worksheet with a SQLite table. The [run procedures](RUN_PROCEDURES.md) include setup, commands and output guidance.
- **[Read the sample report](sample-report/report.html).** Five records match across the two sample datasets. Inspect A-003 to see a counteroffer whose amount changed while the decision stayed the same.
- **[Explore the CDS showcase](campaign.html#group=CG02).** Start with the two CG02 borrowers at 60.01% debt to income. When the Baseline decline floor moves from 60.00% to 60.02%, only one leaves decline. [Follow the two one-rule replays](campaign-insights.html#opening-probes). It applies the tool to archived synthetic applications and lets you explore 320 baseline-to-challenger decision groups.
- **[Audit the CDS decision engine](campaign-insights.html#engine-quality).** Follow the campaign evidence from a policy change to its effect on borrowers, then see how a future CDS version could test a better decision.
- **[Investigate decisions near a cutoff](campaign.html#group=CG02&filter=borderline).** Use the Borderline decisions filter in the application explorer. See where a matched record sits relative to a rule and examine a one-setting sensitivity test. [Study guide](CUTOFF_CASES.md)
- **[Open the project documentation](documentation.html)** for [business requirements](BUSINESS_REQUIREMENTS.md), [validation](VALIDATION.md) and the [change log](CHANGELOG.md).

**Supported inputs.** Choose CSV, TSV, an Excel worksheet (.xlsx), a table in a local SQLite database, a SAS dataset (.sas7bdat), or a single-member SAS transport file (.xpt, v5 or v8) on either side. Excel and SAS files use optional Python dependencies. The guide covers their installation and the type conventions for each reader.

The complete extracted kit works offline in a current Chrome or Edge browser. It includes the operator, working sample, CDS explorer and its decision-group export in **Decision_Group_Scorecard.csv**. [Download the complete offline kit](https://andrew-goad.github.io/enterprise-reconciliation-reporting/CDS_Campaign_Reconciliation.zip) if you are reading this guide online.

## Explore the worked CDS audit

Read **AUDIT_METHOD.md** for the audit question behind the exhibit, illustrated by the difference between the date evidence arrives and the period it covers. The page lets you follow a recorded reason to an application and inspect independently tested rules for the highlighted strategies.

### Three ways through the CDS study

- **Follow a portfolio finding to its applications.** For a rule audit after CG02, select CG06, the policy designed to reduce manual review. All 2,219 changed decisions went from review to decline. Both policies offered credit to the same 29,762 applicants. Select the review-to-decline cell to see the affected applications. Open one for the reasons recorded by each policy.
- **Follow one application to its portfolio.** Choose CG18 and look up APP-00040465. A $47,475.39 request went from manual review to a $19,000 counteroffer. Across this pair, 1,337 gained an offer and 748 lost one. The challenger reached 589 more applicants while offering $187.54 million less principal overall.
- **Check which version of the input reached the decision engine.** Open **comparison-preview.html** for the CG02 mortgage. See how a release changed the requested amount and how to distinguish a source difference from a policy decision. **CAMPAIGN_STORIES.md** links to a worked application in each of the twenty comparisons. The **CDS_Campaign_Scorecard.pdf** and **Campaign_Scorecard.csv** summarize all twenty.

## What was compared

The reading unit is one application in one registered pair. The campaign contains 39 archived runs with 50,000 application records apiece. Twenty registered baseline/challenger comparisons use 31 of those runs and 11 distinct source scenarios. Eight other runs contribute to run-level validation. Each pair uses the same source scenario and matches on application identity. Multiple experiments can reuse an ID or a run. Summing across pairs describes the breadth of the campaign. It cannot give the number of distinct people affected by a single policy rollout.

| Reader question | Counting rule |
| --- | --- |
| Did anything change? | Compare the ten recorded output fields, preserving the difference between a missing value and zero. Count the application once when one or more fields differ. |
| Did the decision change? | Compare approval, counteroffer, manual review and decline. Each application occupies one cell in the four-by-four transition table. |
| Who gained or lost access to an offer? | Approval and counteroffer carry a simulated offer. Crossing into or out of either is an offer gain or loss. Net is gained minus lost. A move between approval and counteroffer can still change terms. |
| How did the dollar amounts move? | Compare total simulated principal offered by each policy. The loss measure is modeled expected loss. Repayment, realized loss and funded volume were outside this campaign. |
| Which source and execution produced the pair? | Check the registered run and scenario, population, application key and execution metadata. Run IDs, timestamps and strategy labels remain available for tracing. They are excluded from counts of output changes. |

The ten outputs are final decision, approved amount, modeled expected loss on the approved amount, estimated monthly payment, approved payment-to-income ratio, primary/secondary/tertiary reason codes, decision path and resolution source. Eleven source attributes cover product, score band, score, income, debt-to-income ratio, requested amount, requested payment and payment-to-income measures, probability of default, loss given default and requested expected loss.

The full published lookup stores one common source profile per application and source run. Same-source evidence comes from its registered relationships, the original PostgreSQL input-consistency controls and the raw rows retained for selected applications. The wider native export has 49 columns in its retained sample. The complete original 1.32 GB flat file is outside the public repository. Full application coverage here applies to the ten published policy outputs.

## Reproduce the replay or export application rows

Install [Python 3.12](https://www.python.org/downloads/) and [Git](https://git-scm.com/downloads). A current PowerShell works for the examples below. On Windows, open a PowerShell window in the extracted kit. A first checkout needs network access. Later replays use local files. On macOS or Linux use python3 in place of py -3.12. The core replay uses the Python standard library.

```powershell
git clone https://github.com/andrew-goad/credit_decisioning_strategy.git ../cds-source
git -C ../cds-source checkout --detach ebd2b8e57f26d5ecc879690c1f513e347ce013dc
New-Item -ItemType Directory -Force ../campaign-results | Out-Null
py -3.12 replay_campaign.py ../cds-source --output ../campaign-results/campaign.json
py -3.12 export_applications.py ../cds-source --group CG18 --application APP-00040465 --output ../campaign-results/one-application.csv
py -3.12 export_applications.py ../cds-source --group CG06 --changed-only --output ../campaign-results/CG06-changed.csv
```

Use one group from CG01 through CG20, or explicitly request all pairs. Omitting the application filter exports every matched row in scope. The changed-only filter means any of the ten fields changed. In the exported table, the before/after columns, changed field list, offer flags and provenance are kept together. A blank numeric field is missing and a numeric zero is retained as zero.

```powershell
py -3.12 export_applications.py ../cds-source --all-pairs --output ../campaign-results/all-pairs.csv
```

The full export produced 1,000,000 rows, 40 columns and 624,794,681 bytes. Allow at least that much free space plus room for any previous export being replaced. Its checksum is in **export_full_receipt.json**. The kit includes the much smaller **CG02_mortgage.csv** as an example.

## Check the results

```powershell
py -3.12 reproduction/verify_package.py .
py -3.12 reproduction/verify_drill.py .
py -3.12 reproduction/verify_narratives.py . ../cds-source
py -3.12 reproduction/independent/independent_campaign_check.py ../cds-source --output ../campaign-results/independent.json
py -3.12 reproduction/independent/verify_explorer_results.py --cds ../cds-source --receipt ../campaign-results/independent.json --site . --output ../campaign-results/explorer-checks.json
py -3.12 reproduction/independent/verify_application_index.py ../cds-source . --output ../campaign-results/index-checks.json
py -3.12 test_campaign_export.py ../cds-source --receipt ../campaign-results/export-checks.json
```

The independent checks cover the 39 archived run totals, 975 run/product/score-band control rows, the 20 decision matrices, ten million application-level field flags, and the featured records behind all 20 narratives. Read **reproduction/independent/** for the captured receipts. For optional browser testing, install Python's playwright package and its Chromium browser, then run **reproduction/verify_browser.py .**. Tests used Chromium on Linux at 320, 390, 768 and 1,440 pixels.

To rebuild the interactive exhibit, work in a fresh copy of the kit and write the campaign and narrative JSON there using replay_campaign.py and build_narratives.py. Run **python prepare_drill.py ../cds-source .** and **python reproduction/build_explorer.py --cds ../cds-source --build .**. The exhibit builder also reads the packaged audit narratives, rule receipts and application traces. To refresh them first, follow AUDIT_METHOD.md. The scorecard can be rebuilt with **python reproduction/make_scorecard.py campaign.json narratives.json ../campaign-results** after installing ReportLab.

## Project context

This is a portable Python replay of the archived CDS campaign, checked against the historical PostgreSQL control tables. The original Enterprise Reconciliation Reporting macro accepts two SAS datasets by library and member name (for example, WORK.A and WORK.B). The proposed native corrections in the linked SAS review kit await licensed qualification. [Read the original input and output contract](INPUT_SCOPE.md). **reproduction/native/NATIVE_SAS.md** supplies its adapter, expected outputs and acceptance procedure. No native SAS execution or Windows desktop test is claimed for this campaign package.

[CDS source revision](https://github.com/andrew-goad/credit_decisioning_strategy/tree/ebd2b8e57f26d5ecc879690c1f513e347ce013dc) · [Enterprise Reconciliation Reporting](https://github.com/andrew-goad/enterprise-reconciliation-reporting)
