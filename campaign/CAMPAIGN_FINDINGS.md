# What did the full credit strategy campaign teach us?

## Two applicants at the same cutoff. Who moves?

Two applicants each owed 60.01% of monthly income in debt payments. The recorded Baseline policy declined both. Its decline floor was 60.00%. Moving that one floor to 60.01% still declined both because equality triggered the rule. At 60.02%, APP-00010877 went to manual review. APP-00007635 stayed declined because a higher-priority rule still blocked the application.

[Open both one-rule replays](campaign-insights.html#opening-probes).

<a id="engine-quality"></a>

## How well did the CDS decision engine work?

The tested decisions followed the written rules. A review of the same 50,000 simulated applications under two policies shows where one of those rules deserves a second look. In CG06, both policies produced 29,762 offers. The challenger sent 2,219 failed counteroffers directly to decline. The baseline would have sent those same applications to a reviewer.

### First change to test — a smaller rounding step

One applicant requested $17,067.92 on a revolving line. The modeled loss limit allowed about $8,743.74. The product rounded down in $500 steps. That last step put the offer below the smallest amount the policy allowed.

| Amount for this application | Dollars |
| --- | ---: |
| After standard rounding | $8,500 |
| Minimum viable offer | $8,533.96 |
| With a $100 step | $8,700 |

$8,700 clears the minimum and stays below the ceiling. The archived challenger declined this application. The smaller step is a proposed test.

[See the recorded decision for APP-00001308](campaign.html#group=CG06&app=APP-00001308)

Of the 2,219 failed cases, 2,055 already fell below the minimum before rounding. Another 89 requested exactly the product minimum, leaving no room for a smaller counteroffer. That leaves 75 cases where rounding erased a viable amount. A second try at $100 increments produced an amount inside all existing limits for 65 of them.

Those 65 simulated amounts total $5,842,700, with about $323,482 in modeled expected loss. For the next CDS version, try the smaller step only after ordinary sizing fails. Check that hard stops still hold, every new amount passes the original limits, and every application outside that group keeps its decision and terms.

### Judge a counteroffer by its amount, too

In the high-balance portfolio, expanding eligibility alone gave one application a $20,000 counteroffer. The complete challenger offered $17,500. For 2,667 CG20 applications, eligibility explained the move from review to counteroffer. Matching the actual offer also required the product cap and sizing rules.

More offers can still mean fewer dollars. Expansion added offers in all three portfolios tested. Total proposed lending fell by $187.54 million in the reference portfolio and by $220.06 million in the near-prime portfolio, and rose by $62.23 million in the high-balance portfolio. Before promoting a challenger, compare new offers, lost offers and resized offers in each portfolio, alongside modeled loss.

[Trace the $17,500 counteroffer](campaign.html#group=CG20&app=APP-00000001)

### Show which rules can explain the same decision

Changing only the product cap reproduced 50,150 of the campaign’s 104,492 changed decisions, including route and amount. In 50,023 the cap was the only minimal explanation. The remaining 127 had an alternative. For CG04 application 677, either the cap or the requested-payment limits independently moved a $665,360.71 approval to manual review. A future decision log should show both explanations and the observed route. A reviewer can then test which setting to change.

[Inspect the two routes to review](campaign.html#group=CG04&app=APP-00000677)

### What the audit establishes and how to repeat it

The archived replay checked the decision, route, resolution and offer amount for 2,000,000 policy-side observations across 20 comparisons. Applications recur across comparisons. The smaller-step experiment covers the failed CG06 counteroffers only. Its exposure and expected loss are modeled. It supplies no observed acceptance, repayment or profit.

To evaluate the business outcome, record which offers customers accept, which loans fund, and repayment and net loss over a common follow-up period. Record how reviewers resolve referred applications. Funded-loan performance alone cannot tell us how declined applicants would have repaid.

To repeat the rounding test, extract the complete campaign kit and use the pinned CDS checkout in the run guide. The calculation reads the archived inputs and writes its result to standard output. The verification option compares it with the supplied evidence.

[Read the reproduction instructions](run-your-own.html#engine-audit-replay) · [Read the rounding evidence](reproduction/audit/cds_rounding_quality.json) · [Read the calculation source](reproduction/audit/audit_cds_rounding.py) · [Validation and scope](VALIDATION.md)

## Counteroffer expansion changed the direction of proposed lending

The same counteroffer rules added 589 offers on the reference portfolio and 566 on the near-prime portfolio. Total proposed lending fell by $187.54m and $220.06m, respectively. On the high-balance portfolio the same rules added 5,651 offers and raised proposed lending by $62.23m.

In the high-balance case 6,347 newly offered applicants added $455.67m. The 696 lost offers removed $133.87m, and applicants with an offer under both policies received $259.58m less in total. That leaves +$62.23m across the portfolio.

For 2,667 high-balance applicants moving from review to a counteroffer, widening eligibility was enough to reproduce the decision. Reproducing the actual offer also required the changed product amount limit and counteroffer sizing rules.

[Trace the high-balance case](campaign.html#group=CG20&app=APP-00000001).

## Which policy settings most often explained a decision?

Changing only the maximum loan amount for the product reproduced the challenger’s decision, route and offer amount in 50,150 of 104,492 changed decisions. In 50,023 cases it was the only minimal explanation. In the other 127, a different set of policy changes could independently produce the same result.

CG04 application APP-00000677 shows why this matters. The Baseline approved $665,360.71. Lowering the product cap alone sent the application to manual review. Changing only the requested-payment limits also sent it to the same review route, with no offer. Crediting the cap as the sole cause would miss that second path. [Open the CG04 application](campaign.html#group=CG04&app=APP-00000677).

In the revolving-credit portfolio (CG14), guardrails removed 6,536 offers and added 773, a net loss of 5,763 offers and $146.16m in proposed lending. The cap alone reproduced 7,409 of its 8,221 changed decisions. It was the only minimal explanation in 7,406. The largest single pattern accounts for 6,944 of these. Another 462 had a second way to match the decision label, but only the cap reproduced the route and amount as well.

The unsecured and broad loss-severity scenarios each lost 4,024 net offers and $106.67m in principal under the same guardrails. Their starting decisions differed for 1,290 application IDs. Checking all 50,000 IDs showed the same change in offer membership and the same change in principal on every ID. Here, identical portfolio deltas really did reflect the same intervention on two different starting portfolios.

## Reproducing a decision and reproducing its dollars

In 16,166 of 104,492 changed decisions (15.5%), the set of policy changes that explained the decision label differed from the set that reproduced the decision, its path and the offered amount.

A final-decision check would miss 182,577 comparisons with another change. The offer amount changed in 132,047. In another 50,530, even the amount stayed the same while reasons or routing changed.

## The seven policy families

### Counteroffer expansion

The three expansion runs added offers. The newly offered high-balance requests were large enough to reverse the direction of total proposed lending.

| Comparison | Scenario | Net offers | Offered principal Δ | Modeled loss Δ |
|---|---|---:|---:|---:|
| [CG18](campaign.html#group=CG18) | Reference portfolio | +589 | −$187.54m | −$4.19m |
| [CG19](campaign.html#group=CG19) | Near-prime mix | +566 | −$220.06m | −$5.87m |
| [CG20](campaign.html#group=CG20) | High balances | +5,651 | +$62.23m | +$0.66m |

- Of 2,790 applications whose final decision changed, 1,514 shared the most frequent pattern. For those applications the only minimal set of tested changes that reproduced the recorded result was product amount limit. [Inspect CG18](campaign.html#group=CG18&app=APP-00000014).
- Of 2,350 applications whose final decision changed, 1,161 shared the most frequent pattern. For those applications the only minimal set of tested changes that reproduced the recorded result was product amount limit. [Inspect CG19](campaign.html#group=CG19&app=APP-00000014).
- Of 7,573 applications whose final decision changed, 2,667 shared the most frequent pattern. For those applications the only minimal set of tested changes that reproduced the recorded result was product amount limit, counteroffer sizing rules and expanded counteroffer eligibility. [Inspect CG20](campaign.html#group=CG20&app=APP-00000001).

### Growth

Growth added offers and increased modeled expected loss in both settings. In CG02, 3,853 Baseline counteroffers cited elevated risk. Of the 1,410 counteroffers that became full approvals, 989 had that reason. Raising the approval risk ceiling from 8% to 10% was enough for 779 of those 989.

| Comparison | Scenario | Net offers | Offered principal Δ | Modeled loss Δ |
|---|---|---:|---:|---:|
| [CG02](campaign.html#group=CG02) | Reference portfolio | +1,363 | +$238.42m | +$8.68m |
| [CG09](campaign.html#group=CG09) | Rates down 2 points | +1,450 | +$284.61m | +$9.28m |

- Of 6,884 applications whose final decision changed, 3,313 shared the most frequent pattern. For those applications the only minimal set of tested changes that reproduced the recorded result was modeled default-risk limits. [Inspect CG02](campaign.html#group=CG02&app=APP-00000011).
- Of 7,229 applications whose final decision changed, 3,378 shared the most frequent pattern. For those applications the only minimal set of tested changes that reproduced the recorded result was modeled default-risk limits. [Inspect CG09](campaign.html#group=CG09&app=APP-00000011).

### Tighter risk

The same tighter default-risk limits explain every final-decision change in these three runs. The near-prime mix lost the most offers of the three.

| Comparison | Scenario | Net offers | Offered principal Δ | Modeled loss Δ |
|---|---|---:|---:|---:|
| [CG01](campaign.html#group=CG01) | Reference portfolio | −1,224 | −$149.28m | −$7.22m |
| [CG10](campaign.html#group=CG10) | Near-prime mix | −1,607 | −$218.15m | −$9.53m |
| [CG12](campaign.html#group=CG12) | Credit stress | −1,506 | −$179.68m | −$9.37m |

- Of 4,510 applications whose final decision changed, 4,510 shared the most frequent pattern. For those applications the only minimal set of tested changes that reproduced the recorded result was modeled default-risk limits. [Inspect CG01](campaign.html#group=CG01&app=APP-00000284).
- Of 5,706 applications whose final decision changed, 5,706 shared the most frequent pattern. For those applications the only minimal set of tested changes that reproduced the recorded result was modeled default-risk limits. [Inspect CG10](campaign.html#group=CG10&app=APP-00000188).
- Of 5,657 applications whose final decision changed, 5,657 shared the most frequent pattern. For those applications the only minimal set of tested changes that reproduced the recorded result was modeled default-risk limits. [Inspect CG12](campaign.html#group=CG12&app=APP-00000188).

### Tighter affordability

Tighter affordability reduced offers in all three runs. Higher-rate portfolios lost more proposed dollars than the reference portfolio under the same policy settings.

| Comparison | Scenario | Net offers | Offered principal Δ | Modeled loss Δ |
|---|---|---:|---:|---:|
| [CG03](campaign.html#group=CG03) | Reference portfolio | −1,486 | −$257.84m | −$3.53m |
| [CG07](campaign.html#group=CG07) | Rates up 2 points | −1,539 | −$282.63m | −$3.83m |
| [CG08](campaign.html#group=CG08) | Rates up 3 points | −1,569 | −$283.65m | −$3.86m |

- Of 3,240 applications whose final decision changed, 1,929 shared the most frequent pattern. For those applications the only minimal set of tested changes that reproduced the recorded result was debt-to-income limits. [Inspect CG03](campaign.html#group=CG03&app=APP-00000102).
- Of 2,912 applications whose final decision changed, 1,879 shared the most frequent pattern. For those applications the only minimal set of tested changes that reproduced the recorded result was debt-to-income limits. [Inspect CG07](campaign.html#group=CG07&app=APP-00000102).
- Of 2,952 applications whose final decision changed, 1,859 shared the most frequent pattern. For those applications the only minimal set of tested changes that reproduced the recorded result was debt-to-income limits. [Inspect CG08](campaign.html#group=CG08&app=APP-00000102).

### Selective counteroffers

Selective counteroffers reduced total proposed lending across all three scenarios. A smaller drop in offer count did not imply a proportionately smaller dollar impact.

| Comparison | Scenario | Net offers | Offered principal Δ | Modeled loss Δ |
|---|---|---:|---:|---:|
| [CG04](campaign.html#group=CG04) | Reference portfolio | −3,471 | −$363.42m | −$8.02m |
| [CG11](campaign.html#group=CG11) | Near-prime mix | −3,125 | −$377.59m | −$10.19m |
| [CG15](campaign.html#group=CG15) | High balances | −1,424 | −$323.39m | −$6.35m |

- Of 6,810 applications whose final decision changed, 5,554 shared the most frequent pattern. For those applications the only minimal set of tested changes that reproduced the recorded result was product amount limit. [Inspect CG04](campaign.html#group=CG04&app=APP-00000014).
- Of 6,001 applications whose final decision changed, 4,832 shared the most frequent pattern. For those applications the only minimal set of tested changes that reproduced the recorded result was product amount limit. [Inspect CG11](campaign.html#group=CG11&app=APP-00000014).
- Of 4,318 applications whose final decision changed, 3,130 shared the most frequent pattern. For those applications the only minimal set of tested changes that reproduced the recorded result was product amount limit. [Inspect CG15](campaign.html#group=CG15&app=APP-00000032).

### Product guardrails

Product guardrails removed the most offers in the revolving-credit mix. The largest reduction in offered dollars occurred in the unsecured-growth mix.

| Comparison | Scenario | Net offers | Offered principal Δ | Modeled loss Δ |
|---|---|---:|---:|---:|
| [CG05](campaign.html#group=CG05) | Reference portfolio | −4,132 | −$110.85m | −$4.33m |
| [CG13](campaign.html#group=CG13) | Unsecured growth | −5,412 | −$165.68m | −$6.26m |
| [CG14](campaign.html#group=CG14) | Revolving-credit expansion | −5,763 | −$146.16m | −$5.81m |
| [CG16](campaign.html#group=CG16) | Unsecured loss-severity stress | −4,024 | −$106.67m | −$4.50m |
| [CG17](campaign.html#group=CG17) | Broad loss-severity stress | −4,024 | −$106.67m | −$4.50m |

- Of 5,862 applications whose final decision changed, 4,930 shared the most frequent pattern. For those applications the only minimal set of tested changes that reproduced the recorded result was product amount limit. [Inspect CG05](campaign.html#group=CG05&app=APP-00000134).
- Of 7,802 applications whose final decision changed, 6,501 shared the most frequent pattern. For those applications the only minimal set of tested changes that reproduced the recorded result was product amount limit. [Inspect CG13](campaign.html#group=CG13&app=APP-00000012).
- Of 8,221 applications whose final decision changed, 6,944 shared the most frequent pattern. For those applications the only minimal set of tested changes that reproduced the recorded result was product amount limit. [Inspect CG14](campaign.html#group=CG14&app=APP-00000012).
- Of 5,728 applications whose final decision changed, 4,666 shared the most frequent pattern. For those applications the only minimal set of tested changes that reproduced the recorded result was product amount limit. [Inspect CG16](campaign.html#group=CG16&app=APP-00000134).
- Of 5,728 applications whose final decision changed, 4,666 shared the most frequent pattern. For those applications the only minimal set of tested changes that reproduced the recorded result was product amount limit. [Inspect CG17](campaign.html#group=CG17&app=APP-00000134).

### Review reduction

The baseline sent failed counteroffers to review. The challenger declined them. All 2,219 decision changes followed that rule while offers and proposed dollars stayed level.

| Comparison | Scenario | Net offers | Offered principal Δ | Modeled loss Δ |
|---|---|---:|---:|---:|
| [CG06](campaign.html#group=CG06) | Reference portfolio | 0 | $0 | $0 |

- Of 2,219 applications whose final decision changed, 2,219 shared the most frequent pattern. For those applications the only minimal set of tested changes that reproduced the recorded result was failed-offer destination. [Inspect CG06](campaign.html#group=CG06&app=APP-00000039).

## Reading the results

Each pair holds its 50,000 synthetic applications fixed. Counts across comparisons reuse application IDs. Source settings were checked before comparing portfolios. The study observes proposed offers and modeled loss. Actual acceptance, funding, loss and profit would require outcome data.

## Borderline decisions across the campaign

27,157 of 237,319 near-cutoff application comparisons changed decision. 210,162 kept their original decision. The denominator counts each application once per comparison across three tracked review bands on both sides. Of the 104,492 total changed decisions, 26.0% were in those bands. An application can appear in several comparisons. The separately measured approval-edge window contained 201 application comparisons. It uses actual approvals and looks up to 0.01 percentage point below an approval review band. Of these, 30 also qualified for an in-band count on either side, including 4 in CG02.

[Read the two 60.01% cases](campaign-insights.html#opening-probes) · [Download the near-cutoff scorecard](Borderline_Narrative_Scorecard.csv).
