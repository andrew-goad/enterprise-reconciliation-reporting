# Enterprise Reconciliation Reporting

**Reconcile records. Explain what changed.** Match two datasets by business key, separate added and missing records, and trace changes in decisions, amounts and reasons to their source versions. Run the comparison on your own data with the included Python tool or original SAS macro.

**Same decision. $4,000 less.** A-003 keeps its counteroffer label while its amount falls from $20,000 to $16,000. The entrance makes the comparison contract visible: five matched keys, one key present only on each side, two decision changes and a third record with changed terms. A separate CG02 case demonstrates source-version checking; CG18 remains a scale example inside the complete explorer.

[Read the evidence and exact run paths](campaign/evidence-provenance.html) · [Portable operator source](campaign/operator/reconcile.py) · [Campaign replay source](campaign/replay_campaign.py) · [Curated collaboration account](docs/AI_COLLABORATION_HISTORY.md)

The numeric scenario-settings fixture in [SCENARIO_SETTINGS.md](campaign/reproduction/audit/SCENARIO_SETTINGS.md) retains the reproduction inputs without requiring a full working conversation. Fresh licensed SAS qualification remains pending.


Compare two program outputs, account snapshots or policy runs. Choose the business key that identifies the same record and the fields that matter. The portable tool can match an Excel worksheet to a SQLite table, for example, and report which records disappeared, which decisions moved and which amounts changed even when the decision label stayed the same. A separate SAS implementation works with named SAS datasets.

The CDS showcase takes the investigation one step further. With archived inputs and policy settings, it tests which rule changes can reproduce a decision, from one application through its decision group to the portfolio total.

[Run your own reconciliation](campaign/RUN_PROCEDURES.md) · [Read the campaign findings](campaign/CAMPAIGN_FINDINGS.md) · [Audit the CDS decision engine](https://andrew-goad.github.io/enterprise-reconciliation-reporting/campaign-insights.html#engine-quality) · [Open the live reconciliation tool](https://andrew-goad.github.io/enterprise-reconciliation-reporting/) · [All six projects](https://andrew-goad.github.io/)

## Bring two datasets

Use two snapshots of the same accounts, two versions of a program's output, or the results from a baseline and a challenger policy. Choose a stable record key and the business fields to compare. Keep run IDs and processing timestamps as context when those values change by design. The output shows matched records, keys present on only one side, and field-level differences. For a Version 8 SAS transport with a declared row count, the portable runner verifies the complete input before it reports a missing account or a changed decision.

| Starting point | First step |
| --- | --- |
| Two named SAS datasets | Assign the libraries, compile the macro, and run the candidate acceptance fixture in a fresh SAS session. The native notes describe the corrections and qualification status. [Native candidate notes](NATIVE_SAS_CANDIDATE.md) · [SAS code](src/enterprise_reconciliation_diagnostic.sas) |
| A local workbook, SQLite table, SAS file or delimited extract | Follow the setup and PowerShell examples. Each side can use a different supported format. For example, select an Excel worksheet for the baseline and a SQLite table for the challenger. [Run procedures](campaign/RUN_PROCEDURES.md) · [Portable operator reference](campaign/operator/OPERATOR.md) |
| A question about why a decision changed | Supply the original inputs and the policy version effective for each run. Apply each policy to the same record and test individual changes and combinations. The showcase uses archived settings from the [Credit Decisioning Strategy Simulator](https://andrew-goad.github.io/credit_decisioning_strategy/#portfolio). [Audit method](campaign/AUDIT_METHOD.md) |

In reports from your own files, open **Inspect a changed record** to see the field values behind a group total. A group can have the same decision on both sides and still contain a $4,000 change in terms. [See the A-003 example](https://andrew-goad.github.io/enterprise-reconciliation-reporting/sample-report/report.html#pair-2)

The local Python runner performs the documented keyed comparisons and emits an offline report with record, field and decision-group downloads. Its field map controls comparison types, missing values and exclusions. The original SAS framework also has controls for tolerances and normalization. Use the guide for the implementation you run. [Input scope](campaign/INPUT_SCOPE.md)

## Two applications at the same decline threshold

In CG02, APP-00010877 and APP-00007635 both had **60.01% debt-to-income**. The recorded Baseline policy declined both at its **60.00%** floor. Changing only the floor to 60.01% still declined both because the rule includes equality. At 60.02%, the first application went to manual review. The second still declined under a higher-priority hard stop. The applicant data stayed fixed throughout the replay.

[Inspect the two decisions in the explorer](https://andrew-goad.github.io/enterprise-reconciliation-reporting/campaign.html#group=CG02&filter=borderline&side=baseline&rule=decline_min_dti&outcome=DECLINE&app=APP-00010877)

### How Growth changed a counteroffer

In CG02, two credit policies evaluated the same 50,000 synthetic applications. A borrower requested an auto loan of **$40,245.87**. Its modeled default risk was **9.2388%** under both policies. The baseline's 8% limit sent the request to counteroffer sizing, which rounded the amount to $40,000. Growth raised the limit to 10% and approved the original request.

Of the 989 counteroffers whose recorded reason cited elevated risk and that became full approvals, **779 qualified from that risk-limit change alone**. The other 210 also needed higher debt-to-income or product amount limits, including two that needed all three changes. The explorer links a portfolio total to its decision groups, each application's original measurements, and the tested policy explanation.

[Read the CG02 walkthrough](campaign/CAMPAIGN_STORIES.md) · [Inspect the parameter replay](campaign/reproduction/cg02_drivers.json)

### What happened to applications close to a policy limit?

Select **Borderline decisions** to see the 15,341 CG02 applications inside a modeled default-risk or debt-to-income band under either policy. The policies flagged 9,892 and 8,960 respectively. The filter counts the 3,511 applications that qualified under both policies once. Select an application to see which rule put it on the list. Worked examples move one threshold and rerun the decision with the applicant and the other rules held fixed. [Open CG02 with the borderline filter selected](https://andrew-goad.github.io/enterprise-reconciliation-reporting/index.html#group=CG02&filter=borderline) · [Reproduce the cutoff study](campaign/CUTOFF_CASES.md)

Fourteen CG02 applications received approval just outside the review band, within **0.01 percentage point** of the risk or debt-to-income boundary on the side that approved them. For one such approval, APP-00029058, modeled risk was **7.5995%**, just below the baseline’s **7.6000%** review boundary. Starting from the baseline’s 8% approval ceiling, five steps of 0.0001 percentage point brought it to 7.9995% and preserved the approval. The sixth step, to 7.9994%, moved the review boundary below the applicant’s risk and sent the same request to manual review. [Explore all 14 approvals](https://andrew-goad.github.io/enterprise-reconciliation-reporting/index.html#group=CG02&filter=borderline&scope=cleared) · [Inspect the tested application](https://andrew-goad.github.io/enterprise-reconciliation-reporting/index.html#group=CG02&filter=borderline&scope=cleared&side=baseline&rule=approve_max_estimated_pd_proxy&outcome=APPROVE&app=APP-00029058)

## Check which source version reached the decision engine

Module 1 produced the applications that Module 2 evaluated. Matching IDs alone accepted both the old and revised inputs. Checking 11 applicant and risk fields against the 50,000 Module 2 baseline decisions exposed 54,006 differences with the old version and zero with the revised version. Follow the $8.07 change in one mortgage request from its source release through both policies in the [version and handoff exhibit](https://andrew-goad.github.io/enterprise-reconciliation-reporting/comparison-preview.html).

## See the effect across portfolios

Counteroffer expansion gave more applicants an offer on each of three tested portfolios. The total amount offered fell by **$187.54 million** on the reference portfolio and **$220.06 million** on the near-prime portfolio. It rose by **$62.23 million** on the high-balance portfolio. The findings reconcile each result to new offers, lost offers and changes for applicants who kept an offer.

The complete showcase covers seven policy families and 20 comparisons. Its one million observations count an application once within each comparison. Runs reuse application IDs. Offered amounts and losses are simulated. [Campaign findings](campaign/CAMPAIGN_FINDINGS.md) · [Evidence and next tests for CDS](campaign/CAMPAIGN_FINDINGS.md#engine-quality) · [20-portfolio comparison](campaign/Campaign_Insights.csv)

Across all 20 comparisons, **27,157 of 237,319** near-cutoff application comparisons changed decision under the challenger. The remaining 210,162 kept their decision. The paired totals and individual decision-group rows show where the changes occurred. [Cutoff results by portfolio and decision group](campaign/Borderline_Narrative_Scorecard.csv)

## Reproduce and review

Download or clone the repository. Open `site/index.html` locally for the website, `site/run-your-own.html` for the operator walkthrough, or `site/campaign-insights.html` for the synthesis. Open `site/comparison-preview.html` for the version handoff. In the offline explorer, choose CG02 and **Borderline decisions** for the worked cutoff replays. Keep the website directory together so the explorer can open its application data. The [release notes](RELEASE_NOTES.md) identify the release assets, file checks and review status.

To reproduce the current release from a tagged checkout, use `git -c core.autocrlf=false clone --branch v1.1.3 https://github.com/andrew-goad/enterprise-reconciliation-reporting.git`. The [release rebuild procedure](release/REBUILD_RELEASE.md) reconstructs the downloads and website in fresh directories and checks the expected hashes. To exercise the navigation on phone and desktop widths, install Python's `playwright` and `pypdf` packages, run `python -m playwright install chromium`, then run `python scripts/verify_pages.py site --receipt ../pages-validation.json`.

- [Business requirements](campaign/BUSINESS_REQUIREMENTS.md) connect the inputs, matching rules and outputs to the use cases.
- [Validation record](campaign/VALIDATION.md) distinguishes the portable comparison checks, policy replay and historical native tests.
- [Campaign reproduction instructions](campaign/START_HERE.md) identify the upstream data revision, required software, commands and expected counts.
- [Code change log](campaign/CHANGELOG.md) covers the application lookup, policy explanations and mixed-format operator. [Development history](docs/AI_COLLABORATION_HISTORY.md) records selected design decisions and their sources.
- [Historical SAS project description](SAS_README_ARCHIVE.md) preserves the original design and dashboard. [Native candidate notes](NATIVE_SAS_CANDIDATE.md) track the successor's source corrections and licensed SAS qualification.

## License

The project code and documentation use the [MIT License](LICENSE). Third-party SAS test fixtures retain their [original notices](campaign/operator/fixtures/sas/LICENSE.txt).
