# How the cutoff study selects applications

The explorer answers two different questions. **Borderline** finds every application near one of three recorded policy cutoffs. **Just cleared the review band** finds actual approvals just outside the review band on its lower side. The separate case study moves one policy setting to find out whether a particular decision changes. Each policy in each comparison uses the same 50,000 original applications as its counterpart.

## The two full-population filters

| Selection | Per-application test on one policy | CG02 result on either policy |
|---|---|---:|
| Borderline | Use the approval maximum for modeled default risk, the approval maximum for debt-to-income, and the severe-decline minimum for debt-to-income. An input qualifies when its distance from the cutoff is at most the larger of the cutoff times the configured buffer and 0.000001. Include both boundaries. | 15,341 |
| Just cleared the review band | Start with an actual final approval. For either approval cutoff above, the input must be at least the lower edge minus 0.0001 and strictly below that edge. A ratio of 0.0001 is **0.01 percentage point**. The exhibit uses this second distance to find approvals just outside the policy screen. | 14 |

Each qualifying ID counts once per comparison in the either-policy result. In CG02 the first group has 9,892 baseline and 8,960 challenger matches including 3,511 shared IDs. The second group has nine baseline and five challenger matches with zero overlap. Across all twenty comparisons these counts sum to 237,319 and 201 appearances respectively. A person represented in several synthetic comparisons contributes one appearance to each qualifying comparison. The policy's full decision engine also evaluates other thresholds including product and payment limits.

## Replaying one setting

The case study takes each comparison's two registered policies in turn. Its source-data check first runs the original policy settings and matches the route and offer amount against all 50,000 stored results on each of the 31 distinct runs used by the comparisons. It then locates the nearest actual input strictly below, at, and strictly above each configured threshold. A missing equality row means none of the 50,000 had that exact value. Several applications may have the same value. The lowest numeric application ID represents tied observations, with the tie count recorded.

For a selected application the borrower record stays fixed, including its requested amount, modeled risk and modeled loss. The experiment independently sets **one policy cutoff** one published input increment below the observed value, equal to the value, and one increment above it. Default-risk inputs use increments of 0.000001. Debt-to-income inputs use 0.0001. A source Section 3 bound or ordering violation yields a missing probe and no decision; for instance, a decline DTI minimum below the configured review ceiling is inadmissible. Otherwise the replay runs decision priority, review flags, offer sizing and feasibility using the other original settings. An existing hard stop can still decline an application that crosses a DTI limit.

The case study also searches a fixed half-percentage-point neighborhood around each nominal cutoff. It counts records for which all three probe settings are lawful and a change between probes leads to a different final decision. For each original final decision it returns the closest such case. The three outcomes answer how the selected setting behaves *around that applicant's value*. Either experimental outcome can differ from the recorded result when the experimental settings are some distance from the registered policy cutoff.

The effective approval-edge example compares a **recorded approval** with the first tighter approval-risk limit that changes its decision. CG02 application APP-00029058 had a 7.5995% modeled risk. The baseline's 8% approval limit and 5% relative buffer put the lower review edge at 7.6%. Its risk fell just 0.0005 percentage points below that edge. At a nominal limit of 7.9995% its $11,399.68 approval held. At 7.9994% the lower edge reached 7.59943%, placing the application inside the review band and sending it to manual review. The replay checks every intervening tick. This account is in the baseline just-cleared cohort.

## Machine-readable records

- `cutoff_cases.json` contains 20 comparisons with the run IDs and three gates on each side. Each gate has full-population counts below, equal and above and one representative for each populated side. The JSON stores the observed ratio, the signed difference from the nominal cutoff, both actual policy decisions, the selected run's recorded route and its decision under each probe. Distances are exact decimal strings. Multiply by 100 to display a difference in percentage points.
- `neighbors` holds the closest actual values from all 50,000 records. In these rows `tied_at_distance` counts all applications at that same value. `demonstrations` conditions first on the original decision and a fully valid, outcome-sensitive three-probe test. In these rows the tie count uses the smallest absolute distance within that subset, and `eligible_count` is the size of that subset. `replay_below`, `replay_at` and `replay_above` describe the **cutoff's** position relative to the observed borrower. Each probe follows the Section 3 validation rule. `null` marks an inadmissible setting. In each half-point neighborhood the sensitive, stable and incomplete-triplet counts sum to its total.
- `approval_edge` holds the CG02 effective-edge case. It records the original, last unchanged and first changed nominal settings and resulting lower edges, decisions and offer amounts. Offer amounts here are integer cents. An absent amount is null.
- `borderline_membership.json` stores a bit for every application, grouped by run and gate. The top layer is the native near-cutoff group. The parallel `cleared_approval` layer is the narrowly defined actual-approval group. Each base64 string decodes to exactly 6,250 bytes. For application sequence `n`, read byte `(n-1) // 8`, then bit `(n-1) % 8`, least significant bit first. A set bit means the application qualifies for that gate on that run. Each layer has per-comparison baseline, challenger, intersection and union counts. Its unique run count is 31.

## Reproduce the study

From the full campaign kit, run the command below with the pinned CDS checkout and a fresh output directory. It uses Python 3.10+ and NumPy; the tested build used Python 3.12.14 and NumPy 2.3.5. The builder verifies the source hashes for the SQL, archived configuration, manifest and all 500 compressed shards. The underlying policy replay reconstructs four additional gate inputs from the original synthetic generator. Both gates and final outcomes have separate native validation records in the campaign's reproduction material.

```powershell
python reproduction/build_cutoff_cases.py $cds --output ./fresh-cutoff-review/cutoff_cases.json
Get-FileHash ./fresh-cutoff-review/cutoff_cases.json
Get-FileHash ./fresh-cutoff-review/borderline_membership.json
```

The builder preserves existing outputs. Review the release's checksum inventory to confirm the two output hashes. Use the release [operator guide](../RUN_PROCEDURES.md) for running a reconciliation on your own files.
