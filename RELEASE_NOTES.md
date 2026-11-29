# Enterprise Reconciliation Reporting 1.1.3

[Open the reconciliation website](https://andrew-goad.github.io/enterprise-reconciliation-reporting/) · [Run your own reconciliation](https://andrew-goad.github.io/enterprise-reconciliation-reporting/run-your-own.html) · [Investigate decision cutoffs](https://andrew-goad.github.io/enterprise-reconciliation-reporting/campaign.html#group=CG02&filter=borderline) · [Read the 20-comparison findings](https://andrew-goad.github.io/enterprise-reconciliation-reporting/campaign-insights.html)

Match two snapshots by a business key and follow a change from the portfolio to the individual record. The original workflow compares named SAS datasets. The portable operator can pair different source formats, including an Excel worksheet with a SQLite table. The campaign exhibit shows what an auditor can learn by testing the policy behind a recorded decision.

## What changed in v1.1.3

The portable reader checks a SAS Version 8 transport’s declared number of observations against both its stored records and the rows Python reads. In the six-account example, account A-006 changed from Decline to Approve. Removing the last 80-byte block from both files previously hid that change. The starter and complete campaign kit now stop with the affected filename and count discrepancy before publishing a report. A genuine five-account export still reports A-006 only in the baseline.

If an earlier comparison used Version 8 transports, rerun it with the complete source exports and this starter. For older transports without a declared count, use the source system’s row total as an independent completeness check. [Validation and replay instructions](https://github.com/andrew-goad/enterprise-reconciliation-reporting/blob/v1.1.3/campaign/VALIDATION.md#v113-sas-transport-completeness)

## Try the portable starter

A-003 received a counteroffer in both versions. The baseline offered **$20,000** and the challenger offered **$16,000**. Counting decisions alone would miss the $4,000 reduction.

[See A-003’s matched records](https://andrew-goad.github.io/enterprise-reconciliation-reporting/sample-report/report.html#pair-2) · [Download the starter ZIP to reproduce this result](https://github.com/andrew-goad/enterprise-reconciliation-reporting/releases/download/v1.1.3/reconciliation-starter.zip)

Extract the ZIP and open PowerShell in the folder containing `operator`. With Python 3.12 installed, run the included CSV example into a new `sample-results` folder.

```powershell
py -3.12 operator/reconcile.py --baseline operator/example/baseline.csv --challenger operator/example/challenger.csv --config operator/example/config.json --output ./sample-results
```

On macOS or Linux, use `python3` in place of `py -3.12`. Open `sample-results/report.html` and open **Inspect a changed record** in the Counteroffer → Counteroffer group. The A-003 row shows the two amounts.

Groups with changed records now offer a changed example directly in the report. In the two-counteroffer audit case, A-001 held at $20,000 while A-003 fell to $16,000. The group shows both the record behind the decrease and the representative for its most common reason when those examples differ. In exact-text comparisons, significant whitespace is identified in the report so two decision labels with different spacing can be read correctly. The CSVs preserve the original text.

The [previous release](https://github.com/andrew-goad/enterprise-reconciliation-reporting/releases/tag/v1.1.2) remains available for reproducing earlier reports.

## What the campaign suggests improving in CDS

[Open the CDS decision-engine quality audit](https://andrew-goad.github.io/enterprise-reconciliation-reporting/campaign-insights.html#engine-quality). Follow a failed counteroffer from its $8,500 rounded amount to a possible $8,700 offer inside the original bounds. See why 65 cases fit the proposed rule and why outcome data would still be needed. The full offline kit includes the source-based calculation and its evidence. Open `campaign-insights.html#engine-quality` in that kit or follow the link from its homepage.

## Choose your download

| Asset | What it contains | Start here |
| --- | --- | --- |
| `CDS_Campaign_Reconciliation.zip` | Complete offline explorer, portable runner, native SAS review kit, study inputs for the explorer, reproduction scripts, requirements, validation and operator guidance | Extract the entire archive into a fresh directory and open `index.html`. Use `START_HERE.md` for the reproducible study. |
| `reconciliation-starter.zip` | Portable operator, small sample datasets, example configuration, tests and setup instructions | Extract in a fresh directory. Open `RUN_PROCEDURES.md` or `operator/OPERATOR.md`. The Python runner quick start uses the ordinary sample files in this ZIP. |
| `native-sas-review.zip` | Source candidate and acceptance materials for the native SAS workflow | Extract into a dedicated directory and follow `START_NATIVE_REVIEW.md`. Licensed SAS 9.4 execution is still pending. |
| `CDS_Campaign_Scorecard.pdf` | Four-page overview of the opening audit case and all 20 strategy comparisons | Open the PDF. Its web links point to the project site. |
| `Campaign_Insights.csv` | Twenty portfolio rows with amounts gained, lost and resized, the leading tested decision rule and a representative application | Read one row per comparison. Applications recur across scenarios. |
| `Borderline_Narrative_Scorecard.csv` | Cutoff results and recorded movements for all 320 decision groups, 20 strategy comparisons and the campaign | Filter by reporting level before summing. Use the comparison-level counts for each policy pair. |
| `SHA256SUMS.txt` | SHA-256 for each of the six assets above | From the download folder, run `Get-FileHash -Algorithm SHA256 .\CDS_Campaign_Reconciliation.zip` and match its digest to the entry for that name. |

## Analytical evidence carried forward from v1.1.0

- The lead CG02 example follows two applications at 60.01% debt-to-income. The actual Baseline decline floor was 60.00%. Both declined at the equality test of 60.01%. At 60.02%, the application with the separate hard stop still declined and the other entered manual review.
- The campaign findings now distinguish two product-cap counts. Changing only the cap reproduced the exact route and offer for 50,150 changed decisions. For 50,023 it was the only minimal explanation. The remaining 127 also had another sufficient explanation.
- The cutoff explorer ties each suggested replay to the selected comparison, policy, measured rule and decision. Borrower-only links open the observed decision group. Qualification of the native SAS source still requires a licensed run.
- The portable reader now protects timestamp identity when matching records or comparing tracked values. The operator guide explains how to supply a precise time when a source representation cannot be compared exactly.
- The scorecard validation checks all 3,751 published numeric values against an independent application-level reconstruction. The distributed scorecards and decision-quality exhibits retain their reviewed analytical results.

The release verifier opens the complete campaign ZIP and checks each worked decision against the archived evidence in both reading formats. This includes whether CG06 declined APP-00001308 and whether the $20,000 and $17,500 CG20 offers are assigned to the policies that produced them. The verifier also checks the exact independently approved HTML and Markdown inside the full ZIP. This protects the recorded Baseline manual review → challenger decline result and the scope of the fallback pilot. The [release verification guide](https://github.com/andrew-goad/enterprise-reconciliation-reporting/blob/v1.1.3/release/REBUILD_RELEASE.md#verify-the-approved-v110-exhibit) gives the approved digests, acceptance tests and procedure for an intentional future edit.

## Included in this release

- Select **Borderline decisions** in the application explorer to find records near an approval or decline rule. See how close the original input came to that policy’s limit and follow the controlled examples to see when changing a threshold moves a decision. In CG02, 3,589 of the 15,341 qualifying applications received different final decisions. The full offline kit includes the cases, a separate view of approvals that just cleared a review band, the campaign scorecard and the source controls.

- The operator compares keyed CSV, TSV, Excel, SQLite and SAS inputs. An optional reader handles SAS datasets and single-member SAS transport files. The run guide covers installation, input layout, keys, parameters, exclusions and mixed-format examples.
- CG02 opens the credit strategy showcase. Within its 989 elevated-risk counteroffers that became full approvals, 779 qualified when only the modeled risk ceiling rose from 8% to 10%. The rest needed another change. Each explanation links the original inputs to a tested rule.
- The campaign explorer and exported explanations cover 20 comparisons of 50,000 matched applications each. The evidence distinguishes a changed decision, a revised offer, and a change in reasons or routing. The change log and validation record identify the underlying tests.
- The separate native candidate addresses documented historical defects. Its source, edit comments and acceptance checks accompany the release for licensed SAS qualification.

## Validation scope

The campaign uses synthetic applications. Its dollar values represent proposed offers and modeled loss. The evidence covers one million matched application comparisons. Counts across different strategies reuse source portfolios and application IDs. Linux execution evidence for the portable operator and the synthetic PostgreSQL policy replay is included in the kit. The native SAS code has a separate test procedure, and the runner's SAS file-reader checks establish portable input handling. Licensed SAS execution and native Windows execution remain unverified.
