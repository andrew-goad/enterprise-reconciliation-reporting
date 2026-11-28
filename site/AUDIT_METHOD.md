# From a changed field to an audit finding

An auditor asks which records should have changed, which ones actually changed, and what explains the difference. In a split test, the two policies see the same synthetic application. A recorded reason is evidence of what the engine reported. It becomes testable when the analyst can reconstruct the relevant instruction from the policy and the inputs available when the decision was made.

## The question behind the tool

Imagine new proof of insurance arrives in April showing coverage that began in February. The received date explains when the new evidence became available. The effective date identifies which periods to examine. For each period, the auditor compares the treatment the rule calls for with the treatment actually posted. An account that received no adjustment can be the most important one to find. This illustration explains the audit question. All measured outcomes in this exhibit come from the synthetic credit strategy campaign.

## How to read the portfolio and application views

1. Establish the same population and input version. The archived campaign defines the twenty baseline/challenger pairs. Application ID and source scenario establish identity. Run identifiers and timestamps document execution. None is counted as a change in customer treatment.
2. Count movement on the selected measure. A final decision can change without moving someone into or out of an offer. Two strategies can return the same decision with different terms or reasons. The explorer shows these measures separately.
3. Follow the most frequent recorded explanation among changed decisions. Each group's pattern uses the baseline decision and primary reason alongside the challenger decision and primary reason. Its denominator is everyone whose final decision changed in the selected pair. Inspect an actual application behind it. A frequent combination of reason codes is a lead for review.
4. Examine a control. A case unchanged on all ten published fields gives the auditor a reference alongside the changed cases. Stable is a description of the observed outputs. Determining whether they should have been stable requires an independently supported expectation.
5. Where the evidence permits, reconstruct the tested rule. Compare the expected treatment with the actual one, including cases where no action occurred. Check both directions, the counting unit and the limits of the evidence.

| What a reviewer sees | Why it matters |
| --- | --- |
| A change expected by the tested rule occurred | Follow a matching application to the exact field, amount or route. |
| The tested rule predicted a change and the output stayed the same | A report limited to changed rows would overlook this case. |
| A move occurred outside the tested condition, or the post-change value differed from the expected one | Examine the source inputs, policy version and reason trail. |
| The necessary inputs, event history or rule text are absent | Record what can be traced and what evidence would resolve the question. |

## Reproduction and scope

The saved results and the source code identify the policy inputs used, the observed outcome and the population each test covers. Synthetic altered records are validation fixtures used to show how a check detects errors. They are kept separate from the campaign results.

These checks address the specific tested policy rules. A portfolio-wide publication on real servicing would need an authoritative policy, effective-dated evidence and transaction history for the operation under review. Approval and counteroffer in this demonstration are simulated offers. The archive contains no observed funding or borrower repayment outcomes.

## What the independent checks found

**Full approvals under growth (CG02).** For each of the same 50,000 original applications, reconstruct whether the full request qualified under the baseline and the challenger. All 100,000 full-approval classifications agreed with the archived decisions. For the 1,410 counteroffer-to-approval cases, the baseline counteroffer calculation also reproduced the archived offer. Then change one, two or all three of the relevant settings while holding the original application and remaining baseline rules fixed. Recalculate the review bands around each affected limit. That last step matters because an applicant can be below a cutoff and still close enough to be referred for review.

Of 3,853 Baseline counteroffers citing elevated risk, 989 became full approvals. Raising the risk ceiling alone qualified 779 of those 989. Of the remaining 210, 180 needed the risk and debt-to-income changes, 28 needed the risk and product amount changes, and two needed all three. For the 23 cases labeled affordability, the payment target limited the *size* of the original counteroffer. All 23 crossed the risk cutoff for a *full approval*. An auditor looking only at the primary reason would miss that distinction. [Inspect a case](campaign.html#group=CG02&app=APP-00003204) · [Review the parameter tests](reproduction/cg02_drivers.json).

**Review reduction (CG06).** Starting from the raw Module 1 inputs and the two parameter snapshots, the replay identified 21,286 applications that had to be tested for a counteroffer. Of those, 19,067 could receive one and 2,219 failed. The policy change directed those 2,219 from review to decline. All moved as expected and none of the other 47,781 moved. Among the failed tests, the modeled-loss ceiling left 1,867 below the minimum offer and the payment ceiling left 263 below it. The remaining 89 would have received the entire original request, which fails the requirement that a counteroffer be smaller. The saved trace provides the calculation for each affected application.

**Can the control catch a mistake hidden by correct totals?** In a deliberately altered copy, an $80,000 auto applicant who should have moved to decline stayed in review. A different application that should have stayed in review moved to decline. The decision matrix and offer totals matched the genuine run. The independent rule check still identified both IDs. See the swap in **reproduction/audit/cg06_controls.json**. The untouched campaign had zero missed, unexpected or misdirected transitions for this tested rule.

**Expanded counteroffers (CG18).** New offers added $207.67 million. Lost offers removed $142.41 million. The 29,014 applicants with offers in both runs received $252.80 million less in aggregate. The result was 589 more offers and $187.54 million less principal. The monetary reconciliation uses exact cents before rounding the display.

For APP-00040465 the challenger recorded an affordability adjustment. Recalculating the competing limits showed that the modeled-loss ceiling set the amount. The $19,000 proposal cleared the new minimum by $9.84. Of all 1,337 applicants who gained an offer, 85 were sent to counteroffer testing on both sides and received a new offer below the old minimum. Twelve shared this applicant's pattern of the modeled-loss cap binding on both sides. The full conditional sizing check covered 21,286 baseline and 23,243 challenger evaluations. An application can appear in both. It verifies the proposed outcome and size after recorded referral. For CG18 the prior decision to refer a case was outside the scope of that test.

## Rerun these audit checks

Open PowerShell in the extracted kit and use the pinned checkout in START_HERE.md. The commands use Python's standard library. Use a fresh output folder for a new run.

```powershell
New-Item -ItemType Directory -Force ../audit-results | Out-Null
py -3.12 reproduction/audit/build_audit_stories.py ../cds-source --output ../audit-results/audit_stories.json
py -3.12 reproduction/verify_cg02_drivers.py ../cds-source --output ../audit-results/cg02_drivers.json
py -3.12 reproduction/audit/check_cg06_rule.py ../cds-source --output ../audit-results/cg06_rule_check.json --changed-traces ../audit-results/cg06_application_traces.json
py -3.12 reproduction/audit/test_cg06_rule.py ../cds-source --output ../audit-results/cg06_controls.json
py -3.12 reproduction/audit/verify_sizing.py ../cds-source --output ../audit-results/cg18_rule_check.json
py -3.12 reproduction/audit/verify_story_totals.py . --output ../audit-results/story_totals_checks.json
```

To recheck the recorded narratives via the wide CSV export, generate all-pairs.csv as described in START_HERE.md. Then run **py -3.12 reproduction/audit/verify_audit_stories.py audit_stories.json ../campaign-results/all-pairs.csv campaign.json --output ../audit-results/audit_story_checks.json**. The checks cover all 313 recorded decision/reason combinations, exact portfolio dollar movements and the application examples behind them. The saved sizing receipt also includes a second conditional case for the CG14 product guardrails. See **reproduction/audit/SIZING_EVIDENCE.md** for the source rule, scope and controls.
