# Borderline narrative review

The public story answers two distinct questions. How many applications sat close to a tracked rule under each recorded policy? For a worked example, which decision changed when just one setting moved? Only the second result supports attributing a difference to that setting within the simulated policy. Credit performance and causal effects on actual borrowers were outside this experiment.

## Trace the numbers

The public `Borderline_Narrative_Scorecard.csv` contains one campaign row, 20 portfolio rows and all 320 possible baseline/challenger decision cells, including empty cells. Choose a single level before calculating totals. Within a pair, a matching application is counted once across the three reported limits and both policies. An application can reappear in another pair. The three limits are the modeled-risk approval ceiling, the debt-to-income approval ceiling and the severe debt-to-income decline floor.

- `matched_application_comparisons` is the denominator at the selected level. `in_tracked_band` counts applications in at least one measured policy review band. `in_band_baseline_only`, `in_band_challenger_only` and `in_band_both_policies` partition that count.
- `decision_changed` counts every changed decision. `in_band_decision_changed` and `in_band_decision_held` partition the in-band count by observed outcome. In-band counts describe proximity. The policy-family replay and individual counterfactuals provide evidence about mechanisms.
- `in_band_any_compared_output_changed` includes a change to any of the ten measured outputs, including the decision itself. In a stable decision cell, it counts changes to the other outputs.
- `just_cleared_approval` counts actual approvals on a qualifying side with an input less than the lower edge of an approval review band and at most 0.01 percentage point below that edge. `just_cleared_also_in_tracked_band` counts an intersection. Across the campaign, 30 of the 201 just-cleared comparisons also qualified for a tracked band. In CG02, 4 of the 14 also qualified. Summing the two cohort totals double-counts the intersection.
- The separate 0.5-percentage-point search selects examples for limited one-rule replays. Its counts have their own denominator. A threshold and a policy buffer measure different distances. When a proposed threshold violates the source SQL's configuration rules, the experiment has no decision at that setting.

For CG02, 15,341 of 50,000 applications sat in a tracked band on either side. Of those, 3,589 changed decision and 11,752 kept it. Of 1,410 counteroffers that became approvals, 492 sat in a tracked band (all baseline only). Of 10,695 approvals that stayed approvals, zero sat inside a tracked band and nine qualified for the separate just-cleared search. The full campaign recorded 27,157 in-band changes out of 237,319 in-band comparisons (11.4%). Those 27,157 represent 26.0% of the 104,492 decisions that changed.

## Changes prompted by the narrative audit

1. An excluded application’s detail could describe it as inside the band or as a just-cleared approval. The renderer now checks membership for the individual policy and rule before describing it, and shows both recorded decisions for excluded cases.
2. Reusing an application ID in another comparison could surface prose specific to CG02 growth. The worked CG02 interpretation now requires the correct comparison, side and parameter. The offline test opens APP-00036598 in CG01 to catch regressions.
3. Ordinary matrix drilldowns now give the selected application’s actual band status and link directly to its measured distances. An unchanged decision or an out-of-band record has an explanation.
4. Campaign insight links open the actual filtered experiment. Public count names explicitly distinguish proximity from changed decisions and changed fields. Portfolio, group and campaign narratives now state what each denominator counts.

The source mechanisms also support the retained leading explanations. For CG01, CG10 and CG12, the modeled-risk limits alone reproduced all modeled review-to-decline transitions. For CG03, CG07 and CG08, the approval-to-review movements arose under debt limits, requested-payment limits, or alternative settings from those two families. For CG20 every newly offered application came from review to counteroffer. Sizing and other output changes retain their own finer-grained replay evidence.

## Reproduce

From the extracted campaign directory, run the existing campaign insight build first if rebuilding its underlying materials. Generate the two cutoff datasets and offline browser assets per `CUTOFF_CASES.md`, then run these commands.

```text
python reproduction/build_borderline_narratives.py
python reproduction/cutoff_validation/verify_borderline_narratives.py --output borderline-narrative-check.json
```

The builder requires Python 3.10+ standard library. The second command also requires Playwright and its Chromium browser. Supply `--chromium PATH_TO_EXECUTABLE` to use an installed Chromium. It checks the complete portfolio and cell counts against the independent, pinned-source validation, renders every portfolio/cell narrative, opens files offline at 390 × 844, follows the approved-edge link and exercises eight application reading paths. The retained receipt is `borderline_narrative_validation.json`. The source validation and archived policy counterfactual receipts sit in this directory. The test calls the documented renderer for all 320 decision cells, including empty cells the visitor cannot select. It visits representative application records through the normal page.

## Verify which policy flagged each application

A decision group can contain the right number of borderline applications and still attribute them to the wrong policy. In CG02, 492 of the 1,410 applications moving from Counteroffer to Approve qualified on the Baseline side alone. A controlled edit reclassified one as Challenger only and made the opposite change in Counteroffer to Counteroffer. Every group denominator and both portfolio totals still balanced. Both earlier checks accepted it. Both corrected checks identify the first incorrect group, metric and count.

The source recount reads 500 checksum-verified shards from CDS revision `ebd2b8e57f26d5ecc879690c1f513e347ce013dc` and the recorded policy parameters. It evaluates qualification for each application on each side, records the two original decisions and compares the ten original output fields. It then counts all eleven published measures within each decision pair, including the approval-edge count and its overlap with the in-band group. The portfolio and campaign totals sum these source counts. The checks cover 3,751 values in the 320 decision pairs, 20 portfolios and one campaign total. The browser also checks the three policy-side counts a reader sees in each of the 131 decision pairs that contain an in-band application.

To check the shipped CSV offline, run from the campaign directory. Python 3.10 or newer is sufficient for the first two commands.

```powershell
python reproduction/cutoff_validation/check_narrative_scorecard.py Borderline_Narrative_Scorecard.csv reproduction/cutoff_validation/original-source-membership.json campaign.json
python reproduction/cutoff_validation/test_scorecard_integrity.py
python reproduction/cutoff_validation/verify_borderline_narratives.py --output narrative-browser-check.json
```

The last command requires Playwright with Chromium installed. Pass `--chromium PATH` to the integrity test to include a browser-only edit on a disposable copy of the site. That control leaves the CSV genuine and changes only the figures the page displays. To rebuild the source counts independently, use the CDS checkout pinned above, then run the first check against the freshly produced JSON.

```powershell
python reproduction/cutoff_validation/verify_cutoff_membership.py /path/to/credit_decisioning_strategy --output fresh-source-counts.json
python reproduction/cutoff_validation/check_narrative_scorecard.py Borderline_Narrative_Scorecard.csv fresh-source-counts.json campaign.json
```
