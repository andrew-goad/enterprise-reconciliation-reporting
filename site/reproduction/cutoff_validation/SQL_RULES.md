# How to read the three policy cutoffs

| Original SQL rule | What equality means |
|---|---|
| Approval risk maximum | Modeled risk equal to the approval maximum passes the risk test for a full approval. The counteroffer risk band starts strictly above that maximum. A hard stop, the review buffer or a different product limit can still determine the decision. |
| Approval debt-to-income maximum | Debt-to-income equal to the approval maximum passes this capacity test. A value strictly above the maximum and below the decline cutoff triggers review on this dimension. |
| Decline debt-to-income minimum | Debt-to-income equal to or above the decline minimum triggers the severe capacity stop. To test release from this stop, raise the policy cutoff strictly above the unchanged applicant's ratio. The next condition can produce approval, a counteroffer, manual review or a decline on other evidence. |

The policy requires the risk cutoffs in this order: approval maximum < counteroffer maximum < review maximum ≤ decline minimum. For debt-to-income the required order is approval maximum < review maximum ≤ decline minimum. A proposed setting that violates these checks has no valid model outcome.

The original borderline flag considers 15 thresholds. For a threshold *t* and configured buffer fraction *b*, a value is inside the band when its absolute distance is at most the larger of *t* × *b* and 0.000001. The exhibit provides membership for its three named gates. Its narrow example search of ±0.5 percentage points serves a separate purpose. Numerical proximity alone does not establish what drove a decision.

Routing checks hard stops first, then severe risk and severe debt-to-income, then the counteroffer path, severe requested structure, manual review and clean approval. A proposed counteroffer also has to pass sizing constraints. These include downward rounding, a positive amount strictly below the request, a viable minimum, and compliance with the exposure, payment and loss caps. One policy unit in this exhibit is 0.0001 percentage points of default risk or 0.01 percentage points of debt-to-income.

The reviewer can find the parameter ordering at lines 6419–6444 and 6479–6486, buffer at 11349–11406, risk tests at 13640–13655, debt-to-income tests at 13780–13793, review and clean-approval flags at 14293–14399, precedence at 17119–17142, offer tests at 19916–19929, and resolution at 23167–23209. [Pinned Module 2 SQL](https://github.com/andrew-goad/credit_decisioning_strategy/blob/ebd2b8e57f26d5ecc879690c1f513e347ce013dc/Module_2_Credit_Policy_Strategy_%26_Decision_Outcome_Simulation_Engine/v1.0/src/module2_credit_policy_strategy_decision_outcome_simulation_engine_v1.0.sql)
