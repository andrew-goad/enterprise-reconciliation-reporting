# What changed when credit policy changed?

[What did the 20 comparisons teach us?](campaign-insights.html) Compare the portfolio dollar changes and the application-level policy explanations side by side.

Two CG02 applicants each had debt payments equal to 60.01% of income. The recorded Baseline decline floor was 60.00%. At a floor of 60.01%, equality still declined both. Moving only that floor to 60.02% sent APP-00010877 to manual review. APP-00007635 remained declined under a higher-priority rule. [Compare the two applicant replays](campaign-insights.html#opening-probes).

Next, inspect [the 1,410 counteroffers that became full approvals under CG02](campaign.html#group=CG02&cell=COUNTEROFFER%2FAPPROVE). The two strategies evaluated the same borrowers. Growth changed how much modeled risk it would accept on a full request, raised its debt-to-income limit, and raised its maximum loan sizes. Those settings affected different applicants in different combinations.

For [one auto-loan applicant](campaign.html#group=CG02&app=APP-00000011), the default-risk estimate was 9.2388%. It exceeded the baseline's 8% limit and qualified under growth's 10% limit. The baseline sent the request through counteroffer sizing, which rounded $40,245.87 down to $40,000. Growth approved the full $40,245.87. The applicant's modeled risk and income stayed the same.

Of the 3,853 Baseline counteroffers citing elevated risk, 989 became full approvals. **For 779 of those 989, changing only the risk limit was enough.** Of the other 210, **180** also needed the higher debt-to-income limit (43% to 46%), **28** also needed the higher product amount limit, and **two** needed all three. These counts include the policy's review bands around each limit. An applicant close enough to a cutoff could still be sent to review. [Check the inputs and rule replay](reproduction/cg02_drivers.json).

In the same portfolio, 1,476 of 19,067 baseline counteroffers moved to review and lost $81,625,000 in simulated offers. Another 16,181 remained counteroffers, yet 8,808 received a larger amount. Select either cell to see the underlying policy settings, recorded reasons and applications.

Then try the [review-reduction audit](campaign.html#group=CG06&app=APP-00000039). An $80,000 applicant could qualify for at most $20,500 under the modeled-loss ceiling, while the policy required a $40,000 minimum. The portfolio shows 2,219 failed counteroffers and the individual check identifies everyone who should move from review to decline. A deliberate two-application swap preserved the portfolio totals and still produced two detectable errors. [Read the audit method](AUDIT_METHOD.md).

The campaign compares 20 pairs of simulated credit strategies. Within each pair, both strategies see the same 50,000 applications and the same borrower inputs. The 1,000,000 comparisons reuse application IDs across scenarios. Portfolio aggregates therefore count **application–comparison pairs**. They cannot be used to estimate the impact of rolling out all 20 challengers to a million borrowers.

The final decision changed in 104,492 comparisons. An additional 182,577 kept the same final decision but changed another recorded output, such as offer terms or a reason code. An offer was gained or lost in 79,999 comparisons. An offer here means approval or counteroffer in the simulation. The archive does not observe acceptance, funding or realized losses.

## Three policy decisions worth investigating

**Did the review queue shrink because more people were approved?** Under [the manual-review reduction policy](campaign.html#group=CG06), all 2,219 changed applications went from review to decline. The same 29,762 applicants still received offers. In [APP-00000039](campaign.html#group=CG06&app=APP-00000039), the baseline referred a failed counteroffer to review and the challenger routed that failed test to decline. The investigator can distinguish a shorter queue from improved access to credit.

**Can more applicants receive offers while the proposed portfolio gets smaller?** The [baseline aggressive-counteroffer comparison](campaign.html#group=CG18) gained 1,337 offers and lost 748, leaving 589 more. The total offered amount declined by $187.54 million. In [APP-00040465](campaign.html#group=CG18&app=APP-00040465), a $47,475.39 personal-loan request that had gone to review received a $19,000 counteroffer under the challenger. The lower aggregate amount reflects the terms across the complete two portfolios.

**Where was the largest pullback in offers?** The [revolving-expansion scenario](campaign.html#group=CG14) lost 6,536 offers and gained 773, leaving 5,763 fewer. The most frequent decision shift was counteroffer to manual review, affecting 6,312 applications. Within revolving lines, 6,155 of 20,052 changed decision (30.7%). In [APP-00000001](campaign.html#group=CG14&app=APP-00000001), the baseline proposed $20,000 on a $29,862.39 request. The challenger referred it to review.

## Every registered comparison

The decision column counts changes among the four final categories. Gain and loss refer to crossing the offer/no-offer boundary. Each case link selects the appropriate historical pair and application inside the local explorer.

| Comparison | Decision changes | Gained an offer | Lost an offer | Net offers | Inspect a case |
|---|---:|---:|---:|---:|---|
| [CG01 · Baseline vs Tighter Synthetic Risk](campaign.html#group=CG01) | 4,510 | 559 | 1,783 | -1,224 | [APP-00000039](campaign.html#group=CG01&app=APP-00000039) |
| [CG02 · Baseline vs Growth Oriented](campaign.html#group=CG02) | 6,884 | 2,839 | 1,476 | +1,363 | [APP-00037759](campaign.html#group=CG02&app=APP-00037759) |
| [CG03 · Baseline vs Tighter Affordability](campaign.html#group=CG03) | 3,240 | 536 | 2,022 | -1,486 | [APP-00000047](campaign.html#group=CG03&app=APP-00000047) |
| [CG04 · Baseline vs Selective Counteroffer Feasibility](campaign.html#group=CG04) | 6,810 | 1,317 | 4,788 | -3,471 | [APP-00000001](campaign.html#group=CG04&app=APP-00000001) |
| [CG05 · Baseline vs Product Guardrails](campaign.html#group=CG05) | 5,862 | 537 | 4,669 | -4,132 | [APP-00000001](campaign.html#group=CG05&app=APP-00000001) |
| [CG06 · Baseline vs Manual Review Reduction](campaign.html#group=CG06) | 2,219 | 0 | 0 | +0 | [APP-00000039](campaign.html#group=CG06&app=APP-00000039) |
| [CG07 · Rate-Up 200bp Baseline vs Affordability Tight](campaign.html#group=CG07) | 2,912 | 395 | 1,934 | -1,539 | [APP-00000102](campaign.html#group=CG07&app=APP-00000102) |
| [CG08 · Rate-Up 300bp Baseline vs Affordability Tight](campaign.html#group=CG08) | 2,952 | 399 | 1,968 | -1,569 | [APP-00000102](campaign.html#group=CG08&app=APP-00000102) |
| [CG09 · Rate-Down 200bp Baseline vs Growth](campaign.html#group=CG09) | 7,229 | 3,019 | 1,569 | +1,450 | [APP-00000029](campaign.html#group=CG09&app=APP-00000029) |
| [CG10 · Near-Prime Baseline vs Tighter Risk](campaign.html#group=CG10) | 5,706 | 764 | 2,371 | -1,607 | [APP-00000039](campaign.html#group=CG10&app=APP-00000039) |
| [CG11 · Near-Prime Baseline vs Selective Counteroffer Feasibility](campaign.html#group=CG11) | 6,001 | 1,181 | 4,306 | -3,125 | [APP-00000001](campaign.html#group=CG11&app=APP-00000001) |
| [CG12 · Credit Stress Baseline vs Tighter Risk](campaign.html#group=CG12) | 5,657 | 495 | 2,001 | -1,506 | [APP-00000020](campaign.html#group=CG12&app=APP-00000020) |
| [CG13 · Unsecured Growth Baseline vs Product Guardrails](campaign.html#group=CG13) | 7,802 | 727 | 6,139 | -5,412 | [APP-00000037](campaign.html#group=CG13&app=APP-00000037) |
| [CG14 · Revolving Expansion Baseline vs Product Guardrails](campaign.html#group=CG14) | 8,221 | 773 | 6,536 | -5,763 | [APP-00000001](campaign.html#group=CG14&app=APP-00000001) |
| [CG15 · High-Balance Baseline vs Selective Counteroffer Feasibility](campaign.html#group=CG15) | 4,318 | 1,182 | 2,606 | -1,424 | [APP-00000026](campaign.html#group=CG15&app=APP-00000026) |
| [CG16 · Unsecured Severity Baseline vs Product Guardrails](campaign.html#group=CG16) | 5,728 | 524 | 4,548 | -4,024 | [APP-00000001](campaign.html#group=CG16&app=APP-00000001) |
| [CG17 · Broad LGD Baseline vs Product Guardrails](campaign.html#group=CG17) | 5,728 | 524 | 4,548 | -4,024 | [APP-00000001](campaign.html#group=CG17&app=APP-00000001) |
| [CG18 · Baseline vs Aggressive Counteroffer Expansion](campaign.html#group=CG18) | 2,790 | 1,337 | 748 | +589 | [APP-00040465](campaign.html#group=CG18&app=APP-00040465) |
| [CG19 · Near-Prime Baseline vs Aggressive Counteroffer Expansion](campaign.html#group=CG19) | 2,350 | 1,201 | 635 | +566 | [APP-00000029](campaign.html#group=CG19&app=APP-00000029) |
| [CG20 · High-Balance Baseline vs Aggressive Counteroffer Expansion](campaign.html#group=CG20) | 7,573 | 6,347 | 696 | +5,651 | [APP-00000001](campaign.html#group=CG20&app=APP-00000001) |

## How to follow the evidence

Each portfolio narrative links an individual application and the largest decision transition. A product's change rate uses all matched applications of that product in the selected pair. The highest rate may occur in a smaller product segment than the one contributing the most changed accounts.

The narratives come from the 500 published CDS archive shards and the historical campaign financial summaries. Each primary transition, modeled offer total, selected applicant and example before/after value was checked against the replay or original record. Use the field list in the explorer to distinguish identity and provenance from the outcome measures.

[Public CDS campaign](https://andrew-goad.github.io/credit_decisioning_strategy/) · [Pinned source and policy documentation](https://github.com/andrew-goad/credit_decisioning_strategy/tree/ebd2b8e57f26d5ecc879690c1f513e347ce013dc)
