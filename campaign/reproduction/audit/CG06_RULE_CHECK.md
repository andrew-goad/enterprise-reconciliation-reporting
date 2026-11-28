# Should this application have moved from review to decline?

CG06 tests one policy change. When a counteroffer cannot satisfy the product rules, the baseline sends the application to review and the challenger declines it. Both policies use the same eligibility thresholds and product terms. An application that never entered counteroffer testing, or that passed the test, should keep its original decision under this change.

## The independent result

| Reconstructed from the application and the policy | Number |
|---|---:|
| Applications inspected | 50,000 |
| Eligible for a counteroffer test | 21,286 |
| Feasible under the common rules | 19,067 |
| Failed the test and should move from review to decline | 2,219 |
| Should retain their prior decision under this rule | 47,781 |
| Expected move observed on the correct application | 2,219 |
| Expected move missing / unexpected move / wrong destination | 0 / 0 / 0 |

Every one of the 47,781 applications outside the target kept the same values on all ten archived policy-output fields. Both strategies offered credit to the same 29,762 applications on the same recorded terms. The test establishes whether the change in failed-counteroffer routing occurred on the intended records. An unchanged result alone cannot validate the original underwriting decision.

## What made a counteroffer infeasible?

For 1,867 of the 2,219, modeled expected loss limited the permissible offer. The amount left after rounding fell below the minimum that policy allowed. For 263 others the payment target limited the amount and the same minimum failed. For the remaining 89, the calculated offer equaled the request. The rules require a counteroffer to be smaller than the request. The code retains tied ceilings and multiple failed requirements together. The measured cohort had no ties between the three calculated ceiling categories.

For the $80,000 auto application APP-00000039, the modeled-loss ceiling was $20,783.45. Increments of $500 left $20,500, below the $40,000 minimum. The baseline sent it for review and the challenger declined it. For APP-00000016 neither strategy tested a counteroffer. Both recorded a debt-to-income review reason. This independent comparison predicts that the second application should stay unchanged under the routing change. Its debt-to-income reason is the original engine’s explanation.

## Method and provenance

1. Read the 50,000 Module 1 v2 original baseline source rows. Validate unique application keys, population identity and coverage. Read the original M2-01 and M2-07 parameter cards, confirm the sole decision-parameter difference and confirm identical product controls.
2. Use the original flags, risk, income ratios, exposure and loss to identify eligibility for ordinary counteroffer testing. Derive the maximum from the request/product cap, payment target and modeled-loss cap. Round down to the product increment. Check the minimum amount, minimum fraction of request, maximum reduction, the strictly smaller counteroffer requirement and the other post-rounding limits.
3. Freeze that source-derived expected population *before reading either archived outcome or reason code*. Compare every expected transition and non-transition with the actual keyed record in the archived pair. The public archive uses a May 28 refreshed baseline and the original May 20 challenger. The policy snapshots describe the historical registered settings.
4. Independently of the routing check, compare the membership of the offer population, the four economic fields on offered accounts, and all ten stored outputs outside the expected target. A change of missing to zero on a correctly routed review-to-decline account is part of the original decision convention.
5. In a separate constructed control, swap the two challenger records for APP-00000016 and APP-00000039 in memory. Both started in review, so the entire portfolio decision matrix survives. The test detects one expected decline missing and one decline on the wrong account. A second control changes a targeted account to approval and confirms the wrong destination is caught. Neither control alters an archived input.

## Reproduce

From this directory, with Python 3.10 or later and an existing local CDS checkout at the pinned revision, run these commands. Choose a results directory outside the source checkout.

```powershell
New-Item -ItemType Directory -Force ../my-results | Out-Null
py -3.12 check_cg06_rule.py PATH_TO_CDS --output ../my-results/cg06_rule_check.json --changed-traces ../my-results/cg06_application_traces.json
py -3.12 test_cg06_rule.py PATH_TO_CDS --output ../my-results/cg06_controls.json
```

The source constants pin the SHA-256 of the original application file, the Module 2 SQL source, the parameter snapshot and the public archive manifest. Each of the 500 compressed archive shards must match that manifest. The JSON receipt links the original business requirement, configured rule, candidate filter and feasibility test, along with both source datasets. The optional `--application APP-00000039` prints an individual reconstruction. The all-affected trace table has one record per independently predicted change. Its file digest and a compact lookup of every expected change are captured in the receipt.

[Original policy card and design intent](https://github.com/andrew-goad/credit_decisioning_strategy/blob/ebd2b8e57f26d5ecc879690c1f513e347ce013dc/Module_2_Credit_Policy_Strategy_%26_Decision_Outcome_Simulation_Engine/v1.0/src/module2_credit_policy_strategy_decision_outcome_simulation_engine_v1.0.sql#L2625-L2644) · [Ordered routing and feasibility requirements](https://github.com/andrew-goad/credit_decisioning_strategy/blob/ebd2b8e57f26d5ecc879690c1f513e347ce013dc/Module_2_Credit_Policy_Strategy_%26_Decision_Outcome_Simulation_Engine/v1.0/docs/MODULE_2_BUSINESS_REQUIREMENTS.md#L96-L104)
