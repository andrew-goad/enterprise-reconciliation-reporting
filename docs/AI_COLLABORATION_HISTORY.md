# Why did a $40,000 counteroffer become a full approval?

One synthetic auto-loan applicant requested $40,245.87. One policy offered $40,000. A second, called Growth, approved the full request. When an early ChatGPT summary grouped changes like this under elevated risk, Andrew Goad asked, **“But why did that happen?”** He wanted to know what Growth had changed. [Inspect this applicant’s two decisions](https://andrew-goad.github.io/enterprise-reconciliation-reporting/campaign.html#group=CG02&app=APP-00000011).

## Test the explanation on everyone who moved

The applicant’s modeled chance of default was 9.2388%. The first policy capped full approvals at 8% and rounded the counteroffer down to $40,000. Raising the ceiling to 10% was enough to approve the full request. Andrew asked ChatGPT to carry the explanation from one application to the group and the portfolio. That became requirement BR-13. [Read BR-13 in the requirements table](../campaign/BUSINESS_REQUIREMENTS.md#from-input-to-finding).

Across the same 50,000 applications, 1,410 counteroffers became full approvals under Growth. Of those, 989 had carried a reason citing elevated risk. The analyst’s replay changed one limit at a time, then tried combinations. The table shows the smallest set of changes sufficient for each of those 989 applications.

| Limits that had to rise | Applications |
| --- | ---: |
| Default risk alone | 779 |
| Default risk and debt payments as a share of income | 180 |
| Default risk and maximum loan amount | 28 |
| All three limits | 2 |

For 210 applicants, the recorded reason left out at least one other constraint. Readers can inspect the saved results in the [decision group](https://andrew-goad.github.io/enterprise-reconciliation-reporting/campaign.html#group=CG02&cell=COUNTEROFFER%2FAPPROVE). Analysts can [rerun the policy checks](../campaign/reproduction/verify_cg02_drivers.py) and compare their output with the [saved replay](../campaign/reproduction/cg02_drivers.json).

## Catch a recommendation the evidence could not support

Andrew also asked whether the comparison exposed a rule worth improving. In a separate group, ordinary rounding prevented 75 otherwise feasible counteroffers. A second attempt in $100 increments fit the existing limits for 65. An independent auditor changed the recommendation to use that increment on *every* counteroffer. The previous release check accepted the broader claim. The revised check compares both published reading files with independently approved copies. The auditor reported that the edit failed, and Andrew approved v1.1.0 for publication. [Recommendation](../campaign/CAMPAIGN_FINDINGS.md#engine-quality) · [Release test](../release/test_engine_quality_gate.py)

## How the analyst guide began

In February 2026, Andrew supplied Gemini with his SAS code and operator guide to format. When Gemini returned part of the guide, he asked it to “please do the entire text.” In March he pointed out that his supporting documents already existed as SAS files. Gemini then agreed that the documents could stay in SAS format. Analysts can open the [job aid](reconciliation_job_aid.sas), [learning guide](reconciliation_learning_aid.sas) and [output definitions](reconciliation_outputs_ref.sas) alongside the code.

In September, ChatGPT’s review highlighted Andrew’s comparison rules and analyst handoff. It found insufficient evidence for claims about machine learning and processing scale. The [native SAS guide](../NATIVE_SAS_CANDIDATE.md) identifies the licensed execution still needed to qualify the revised program. The policy question and publication approval come from Andrew’s later build discussion. The February and March exchanges come from his Gemini activity.
