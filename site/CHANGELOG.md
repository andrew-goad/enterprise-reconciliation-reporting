# Enterprise Reconciliation Reporting · Change log

## v1.1.3 · Detect incomplete SAS transport files

A transfer can lose an entire 80-byte block and still look like a shorter valid file. The portable reader now uses the Version 8 member header, the stored observation width, the final padding and the decoded row count to check completeness before publishing results. The 20,000- and 20,001-row fixtures declare their own counts. Added coverage for a lost final decision, a genuine smaller export, older headers without a count and a decoder that returns too few rows.

## v1.1.2 · Inspect the record behind a group change

Added an in-page changed-record example for portable report groups, including changes to terms under an unchanged decision. A separate leading-reason example can still be inspected. HTML identifies meaningful whitespace in exact comparisons. CSV exports retain the source text. Refreshed the saved sample, the portable starter, the complete campaign kit and their published reports.

## v1.1.1 · Reusable starter and clearer first example

Application A-003 opens the teaching example on a terms-only change. The portable guide distinguishes local files from the full CDS exhibit. The hosted opening loads the saved campaign evidence separately so the matched rows and starter link can appear first. The complete offline kit keeps the data embedded. The hosted guide now includes its referenced operator and native documentation. The three operator downloads carry the project MIT license and preserve third-party fixture notices.

## v1.1.0 RC4 · Verify what each decision claim means

A correct dollar amount could appear beside the wrong policy and still pass the exhibit check. Release verification now opens the full download and checks the amount against its policy, the direction of the change, the archived borrower outcome, and the destination of each labeled case link. The same checks cover the website exhibit and the offline Markdown. The independent re-audit supplied eight altered examples to exercise these checks. The archived campaign and the exhibit retain their RC3 results.

## v1.1.0 RC3 · CDS decision-engine quality audit

Added a linked engine-quality section to the tool homepage and campaign findings, with the same analysis in the offline reading copy. The CG06 review-to-decline result now leads to a bounded test of counteroffer rounding. Two further improvements follow from the CG20 sizing replay and overlapping CG04 reasons. Each worked example links to the archived application.

The full release kit includes the source-based rounding calculation, saved evidence, verification and run instructions. Releases preserve the prior campaign decisions and reports for comparison. This change introduces no CDS production policy or new lending campaign.

## v1.1.0 audit corrections · RC2

The full CG14 application membership also corrects the independent report. The cap was the sole minimal explanation of 7,406 exact outcomes. It reproduced 7,409 when alternatives are included. One wording accounts for 6,944. Another 462 had another way to match the label, but only the cap reproduced the full route and amount.

| Change | Why it matters |
| --- | --- |
| Protect the stored precision of SAS and Excel temporal values before forming a key or comparing a field. | Two transactions half a second apart can belong on opposite sides of a reconciliation. |
| Select controlled replays using the active strategy, policy side, gate and recorded outcome. Match borrower-only links to the actual decision group. | A reader can follow a named application from its original outcome to the evidence for that same case. |
| Bind the lead cutoff story to the original 60.00% Baseline setting. Distinguish sole from alternative explanations and state the population behind the Growth count. | The equality test, recorded policy, and isolated policy change answer different questions. |
| Verify all eleven numeric scorecard fields at the campaign, portfolio and decision-group levels against original application membership. | Moving cases between policy sides can leave portfolio and decision totals intact. |
| Correct native transposed value-column naming and check producer completion plus the receipt for the current invocation. | A valid SAS variable name can affect the comparison, and an earlier successful run cannot qualify a later one. |
| Direct GitHub README exhibit links to Pages, preserve offline paths and control the generated guide's line endings. | GitHub visitors reach interactive content and operators can rebuild a portable site. |

The release uses the retained synthetic lending campaign. See [validation](VALIDATION.md) for executed checks and open platform qualifications.

## Explain decisions near a policy cutoff

An audit can start with an applicant who landed just inside or outside a rule. The **Borderline decisions** filter in the application explorer traces those recorded applications back to the decision and tests what happens when the analyst changes one named policy setting. Keeping the applicant and the remaining settings fixed makes it possible to see another rule continue to control the decision. The complete campaign kit now includes the filter, the separate just-cleared approval selection, reconciled cutoff narratives for each portfolio and decision group, application evidence, a campaign scorecard, and rebuild instructions. The source strategy runs, portable operator and campaign scorecards retain their prior results. [Read the cutoff study](CUTOFF_CASES.md)

## Carry the decision evidence through all twenty comparisons

The full-campaign replay now starts from the source application inputs and versioned settings, then reconstructs each final outcome, route, resolution and principal. Separate tests reapply reason-ranking rules and recalculate the approved financial measures. The counterfactual replay holds an application’s inputs fixed and changes policy families, preserving jointly required and alternative explanations. The application exporter can now append the shared measurements and a plain-language policy explanation using `--with-policy-explanation`. Standard exports retain their 40-column contract.

This exposed 50,530 same-decision, same-amount applications that still changed a reason or their handling. The reason evidence preserves all eligible candidates before picking the three reported slots. The complete residual lookup ties each of the 50,530 applications to its reconstructed evidence and to the tested policy-family changes. It preserves 72 cases with multiple sufficient explanations. A separate native PostgreSQL control exercised the original policy code on 2,246 stratified applications with 35,728 policy substitutions. The campaign now has a separate synthesis of recurring strategic trade-offs and a route from the portfolio level to a group and individual case.

## Explain policy changes at three levels

The CDS explorer now ties a portfolio shift to the baseline/challenger decision group and a matched application. In CG02, readers can follow a smaller offer that became a full approval and see the applicant’s unchanged estimated default risk alongside both policies’ ceilings. Across 50,000 applications in CG02, the independent check reproduced all 100,000 full-approval outcomes. Of 989 risk-labeled moves from counteroffer to full approval, the higher risk ceiling alone sufficed for 779. The other 210 also needed changes to another limit. The portfolio-wide evidence reconciles 320 decision groups and checks both the outcome and amount whenever the archive records an offer-sizing test. Each description identifies whether it reports an observed output, checks a threshold with source evidence or leaves a question unresolved. This addresses an audit gap in relying on the change count or on a system’s recorded reason alone.

## Native SAS returns to the first worked example

Andrew identified SAS datasets as his original use of the tool. The overview and three run guides now begin with two native SAS tables, their shared loan and customer keys, and the expected change to one balance. The source inspection ties the call to the pinned macro and its original UAT. The validation record identifies the separate evidence for personal use, code inspection and the eight portable SAS reader tests. Existing cross-format runs remain available, with a direct route to the supplied SAS transport example.

## Earlier revision · Input formats and dataset identity

- This revision introduced a keyed dataset comparison and used an Excel worksheet paired with a SQLite table as the first example. The historical SAS program also takes dataset inputs by library and member name.
- The Python starter can choose different input formats on its baseline and challenger sides. It reads CSV and TSV, XLSX worksheets, local SQLite tables, SAS7BDAT datasets and single-member XPORT v5/v8 transport files. The run guide explains how to choose the worksheet or table, which software each path needs, and how keys and missing values are read.
- The same matching and reporting logic evaluates the prepared inputs. The existing CSV example and the pinned CDS campaign provide regression checks. Reproduce the mixed-format comparison with the run guide and the checks listed in VALIDATION.md.

## Earlier revision · Enterprise reconciliation tool and CDS showcase

Private review revision prepared November 27, 2026. The source campaign is the same set of archived decisions used in the previous private exhibit. The revised front page introduces the reusable local two-file comparison tool. CDS supplies the portfolio-scale example and its historical evidence.

| Change | Why it was made | How to review it |
| --- | --- | --- |
| The homepage leads with the Enterprise reconciliation tool and a direct route to setup, a working sample and the local run. | A first-time visitor can see how to apply the tool to their own CSVs before choosing an example dataset. | Open index.html, follow Run your own reconciliation, and inspect the sample report. |
| Within the CDS showcase, CG02 opens first. The direct links for previous audit cases are retained. | Readers can begin with a policy that gained offers for some applicants and removed them for others. The comparison also demonstrates a change in upstream input version. | Open the campaign with no saved fragment, then open a direct CG06 or CG18 application link. |
| Added a narrative for each baseline-to-challenger decision group across all twenty comparisons. | Net growth in offers can conceal applicants who lost an offer. Stable decisions can conceal changes to their offer amounts or reasons. | In CG02 inspect counteroffer to manual review, the counteroffer-to-counteroffer diagonal, and an empty cell. Follow a populated cell to its application records. |
| Added a reusable local operator for two CSV extracts, a working sample and an upfront run guide. | Readers can pair their own records, choose the fields relevant to the business question and inspect differences at the appropriate level. | Extract the starter from Run your own reconciliation and execute the supplied example. Reconcile unmatched keys and inspect the row and field outputs. The same operator reproduced the twenty archived campaign comparisons. |
| Added requirements, validation evidence and a navigable project guide. | A reviewer needs to know which rules were tested independently, which were recorded by the source system, and what remains unqualified. | Use documentation.html for the reader's guide. Follow the validations and file references in VALIDATION.md. |

## Earlier private audit revision

- Added recorded-reason narratives for all twenty portfolio comparisons, exact principal reconciliations and links to the underlying applications. This exposed changes to offer amounts among applicants who kept the same final decision.
- Reconstructed the CG06 routing rule from the original inputs and parameters. A deliberately altered case swapped a decline and a review between two applicants. The independent check detected one missed and one unexpected decline despite the identical transition matrix.
- Recalculated the CG18 offer size using the source product parameters. This explained why APP-00040465 could receive $19,000 after the minimum percentage fell and identified the binding modeled-loss ceiling. The sizing result applies to accounts already referred for this test.
- Added an offline explorer, campaign scorecard, wide paired CSV export command and source-verification receipts. The separate historical SAS implementation continues to require native qualification.
