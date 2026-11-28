# What set the $19,000 counteroffer?

Application APP-00040465 requested $47,475.39 under both policies in CG18. Its recorded primary challenger reason says affordability adjustment. To identify which rule actually set the dollar amount, we reconstructed the product, payment-burden and modeled-loss ceilings from the source application and each policy’s archived settings, selected the smallest ceiling, rounded down to the product’s $500 increment, and checked the minimum offer. Classification uses exact source values. The table shows dollars rounded for display.

| Independent calculation | Baseline | Challenger |
| --- | ---: | ---: |
| Maximum from product terms | $35,000.00 | $30,000.00 |
| Maximum from payment burden | $33,582.37 | $29,707.48 |
| Maximum from modeled expected loss | $23,854.37 | $19,083.50 |
| Maximum after rounding down | $23,500.00 | $19,000.00 |
| Minimum counteroffer | $23,737.70 (50%) | $18,990.16 (40%) |
| Distance from minimum | $237.70 below | $9.84 above |
| Recorded result | Manual review | $19,000 counteroffer |

**How much of the portfolio does this explain?** Of CG18’s 1,337 offer gains, 85 had an actual counteroffer evaluation under both policies. In each of these 85, the old candidate failed its minimum and the new offer was below that old minimum. On 12 of the 85, the loss ceiling was the sole limiting ceiling in both runs, as in this case. The other 1,252 gains took different routes into or out of testing. Using the application’s explanation for all 1,337 would overstate its reach.

**A useful unchanged case.** Auto application APP-00000011 requested $40,245.87. The baseline minimum was $20,122.94 and the challenger minimum $18,110.64. Both exceeded the minimum with the same $40,000 rounded offer. All ten recorded policy fields remained equal.

**When feasibility does not determine routing.** In CG14, revolving-line applicant APP-00000001 received a $20,000 baseline offer. The challenger recorded preliminary manual review for severe requested structure. A hypothetical $16,000 would satisfy the challenger’s sizing calculation. The case never reached that test in the recorded challenger route. The sizing check alone cannot identify it as a missed offer.

## What was checked

| Comparison | Baseline applications recorded as tested | Challenger applications recorded as tested | Disagreement on disposition or offer amount |
| --- | ---: | ---: | ---: |
| CG18 | 21,286 | 23,243 | 0 |
| CG14 | 21,806 | 16,874 | 0 |

All 500 original shard digests and the application manifest and parameter snapshot were verified. Cohorts include applicants who passed and applicants who failed. Membership comes from the recorded route to the test. The independent calculation evaluates dollar feasibility and the disposition conditional on that route. Eligibility for preliminary referral, omitted referrals, unrelated rule stages and subsequent loan funding are outside this check. CG18’s M2-01 baseline lookup reflects the May 28 archive refresh compared to the historical registered settings. The other three run slices have original observation timestamps.

Two artificial requests kept the featured challenger’s economics fixed and varied the request around the 40% floor. A $47,500.00 request set the minimum at exactly $19,000 and passed. A $47,500.01 request put the unrounded minimum above $19,000 and failed. The checker also detected an artificial $18,500 offer and an artificial missing offer in a case that had reached feasibility testing.

In PowerShell, run the standard-library verifier against the pinned CDS checkout and write the result to a fresh path.

```powershell
py -3.12 verify_sizing.py PATH_TO_CDS --output fresh-sizing-checks.json
```

[Written business requirements BR-04 and BR-05](https://github.com/andrew-goad/credit_decisioning_strategy/blob/ebd2b8e57f26d5ecc879690c1f513e347ce013dc/Module_2_Credit_Policy_Strategy_%26_Decision_Outcome_Simulation_Engine/v1.0/docs/MODULE_2_BUSINESS_REQUIREMENTS.md#requirements-and-acceptance-evidence) · [Archived run and product parameters](https://github.com/andrew-goad/credit_decisioning_strategy/blob/ebd2b8e57f26d5ecc879690c1f513e347ce013dc/Module_2_Credit_Policy_Strategy_%26_Decision_Outcome_Simulation_Engine/v1.0/outputs/module2_credit_policy_strategy_decision_outcome_simulation_engine_v1.0_OUTPUT_strategy_run_parameter_snapshot.csv) · [Original SQL sizing and rounding](https://github.com/andrew-goad/credit_decisioning_strategy/blob/ebd2b8e57f26d5ecc879690c1f513e347ce013dc/Module_2_Credit_Policy_Strategy_%26_Decision_Outcome_Simulation_Engine/v1.0/src/module2_credit_policy_strategy_decision_outcome_simulation_engine_v1.0.sql#L19644-L20024)
