# What did the full credit strategy campaign teach us?

Expanding counteroffers gave more applicants an offer in all three simulations. Only the high-balance portfolio grew in total dollars offered.

## Counteroffer expansion changed the direction of proposed lending

The same counteroffer rules added 589 offers on the reference portfolio and 566 on the near-prime portfolio. Total proposed lending fell by $187.54m and $220.06m, respectively. On the high-balance portfolio the same rules added 5,651 offers and raised proposed lending by $62.23m.

In the high-balance case 6,347 newly offered applicants added $455.67m. The 696 lost offers removed $133.87m, and applicants with an offer under both policies received $259.58m less in total. That leaves +$62.23m across the portfolio.

For 2,667 high-balance applicants moving from review to a counteroffer, widening eligibility was enough to reproduce the decision. Reproducing the actual offer also required the changed product amount limit and counteroffer sizing rules.

[Trace the high-balance case](campaign.html#group=CG20&app=APP-00000001).

## Which policy settings most often explained a decision?

Changing only the product's maximum loan amount reproduced the challenger's decision, route and offer amount in 50,023 of 104,492 changed decisions (47.9%). The modeled default-risk limits alone explained 22,564. These frequencies reflect the particular strategies tested.

In the revolving-credit portfolio, guardrails removed 6,536 offers and added 773, a net loss of 5,763 and $146.16m in proposed lending. The product amount limit alone reproduced 6,944 of its 8,221 decision changes.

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

- Of 2,790 applications whose final decision changed, product amount limit alone reproduced the recorded result for 1,514. [Inspect CG18](campaign.html#group=CG18&app=APP-00000014).
- Of 2,350 applications whose final decision changed, product amount limit alone reproduced the recorded result for 1,161. [Inspect CG19](campaign.html#group=CG19&app=APP-00000014).
- Of 7,573 applications whose final decision changed, product amount limit, counteroffer sizing rules and expanded counteroffer eligibility together reproduced the recorded result for 2,667. [Inspect CG20](campaign.html#group=CG20&app=APP-00000001).

### Growth

Growth added offers and increased modeled expected loss in both tested settings. In CG02, raising the default-risk limit alone explains 779 of 989 counteroffers labeled elevated risk.

| Comparison | Scenario | Net offers | Offered principal Δ | Modeled loss Δ |
|---|---|---:|---:|---:|
| [CG02](campaign.html#group=CG02) | Reference portfolio | +1,363 | +$238.42m | +$8.68m |
| [CG09](campaign.html#group=CG09) | Rates down 2 points | +1,450 | +$284.61m | +$9.28m |

- Of 6,884 applications whose final decision changed, modeled default-risk limits alone reproduced the recorded result for 3,313. [Inspect CG02](campaign.html#group=CG02&app=APP-00000011).
- Of 7,229 applications whose final decision changed, modeled default-risk limits alone reproduced the recorded result for 3,378. [Inspect CG09](campaign.html#group=CG09&app=APP-00000011).

### Tighter risk

The same tighter default-risk limits explain every final-decision change in these three runs. The near-prime mix lost the most offers of the three.

| Comparison | Scenario | Net offers | Offered principal Δ | Modeled loss Δ |
|---|---|---:|---:|---:|
| [CG01](campaign.html#group=CG01) | Reference portfolio | −1,224 | −$149.28m | −$7.22m |
| [CG10](campaign.html#group=CG10) | Near-prime mix | −1,607 | −$218.15m | −$9.53m |
| [CG12](campaign.html#group=CG12) | Credit stress | −1,506 | −$179.68m | −$9.37m |

- Of 4,510 applications whose final decision changed, modeled default-risk limits alone reproduced the recorded result for 4,510. [Inspect CG01](campaign.html#group=CG01&app=APP-00000284).
- Of 5,706 applications whose final decision changed, modeled default-risk limits alone reproduced the recorded result for 5,706. [Inspect CG10](campaign.html#group=CG10&app=APP-00000188).
- Of 5,657 applications whose final decision changed, modeled default-risk limits alone reproduced the recorded result for 5,657. [Inspect CG12](campaign.html#group=CG12&app=APP-00000188).

### Tighter affordability

Tighter affordability reduced offers in all three runs. Higher-rate portfolios lost more proposed dollars than the reference portfolio under the same policy settings.

| Comparison | Scenario | Net offers | Offered principal Δ | Modeled loss Δ |
|---|---|---:|---:|---:|
| [CG03](campaign.html#group=CG03) | Reference portfolio | −1,486 | −$257.84m | −$3.53m |
| [CG07](campaign.html#group=CG07) | Rates up 2 points | −1,539 | −$282.63m | −$3.83m |
| [CG08](campaign.html#group=CG08) | Rates up 3 points | −1,569 | −$283.65m | −$3.86m |

- Of 3,240 applications whose final decision changed, debt-to-income limits alone reproduced the recorded result for 1,929. [Inspect CG03](campaign.html#group=CG03&app=APP-00000102).
- Of 2,912 applications whose final decision changed, debt-to-income limits alone reproduced the recorded result for 1,879. [Inspect CG07](campaign.html#group=CG07&app=APP-00000102).
- Of 2,952 applications whose final decision changed, debt-to-income limits alone reproduced the recorded result for 1,859. [Inspect CG08](campaign.html#group=CG08&app=APP-00000102).

### Selective counteroffers

Selective counteroffers reduced total proposed lending across all three scenarios. A smaller drop in offer count did not imply a proportionately smaller dollar impact.

| Comparison | Scenario | Net offers | Offered principal Δ | Modeled loss Δ |
|---|---|---:|---:|---:|
| [CG04](campaign.html#group=CG04) | Reference portfolio | −3,471 | −$363.42m | −$8.02m |
| [CG11](campaign.html#group=CG11) | Near-prime mix | −3,125 | −$377.59m | −$10.19m |
| [CG15](campaign.html#group=CG15) | High balances | −1,424 | −$323.39m | −$6.35m |

- Of 6,810 applications whose final decision changed, product amount limit alone reproduced the recorded result for 5,554. [Inspect CG04](campaign.html#group=CG04&app=APP-00000014).
- Of 6,001 applications whose final decision changed, product amount limit alone reproduced the recorded result for 4,832. [Inspect CG11](campaign.html#group=CG11&app=APP-00000014).
- Of 4,318 applications whose final decision changed, product amount limit alone reproduced the recorded result for 3,130. [Inspect CG15](campaign.html#group=CG15&app=APP-00000032).

### Product guardrails

Product guardrails removed the most offers in the revolving-credit mix. The largest reduction in offered dollars occurred in the unsecured-growth mix.

| Comparison | Scenario | Net offers | Offered principal Δ | Modeled loss Δ |
|---|---|---:|---:|---:|
| [CG05](campaign.html#group=CG05) | Reference portfolio | −4,132 | −$110.85m | −$4.33m |
| [CG13](campaign.html#group=CG13) | Unsecured growth | −5,412 | −$165.68m | −$6.26m |
| [CG14](campaign.html#group=CG14) | Revolving-credit expansion | −5,763 | −$146.16m | −$5.81m |
| [CG16](campaign.html#group=CG16) | Unsecured loss-severity stress | −4,024 | −$106.67m | −$4.50m |
| [CG17](campaign.html#group=CG17) | Broad loss-severity stress | −4,024 | −$106.67m | −$4.50m |

- Of 5,862 applications whose final decision changed, product amount limit alone reproduced the recorded result for 4,930. [Inspect CG05](campaign.html#group=CG05&app=APP-00000134).
- Of 7,802 applications whose final decision changed, product amount limit alone reproduced the recorded result for 6,501. [Inspect CG13](campaign.html#group=CG13&app=APP-00000012).
- Of 8,221 applications whose final decision changed, product amount limit alone reproduced the recorded result for 6,944. [Inspect CG14](campaign.html#group=CG14&app=APP-00000012).
- Of 5,728 applications whose final decision changed, product amount limit alone reproduced the recorded result for 4,666. [Inspect CG16](campaign.html#group=CG16&app=APP-00000134).
- Of 5,728 applications whose final decision changed, product amount limit alone reproduced the recorded result for 4,666. [Inspect CG17](campaign.html#group=CG17&app=APP-00000134).

### Review reduction

The baseline sent failed counteroffers to review. The challenger declined them. All 2,219 decision changes followed that rule while offers and proposed dollars stayed level.

| Comparison | Scenario | Net offers | Offered principal Δ | Modeled loss Δ |
|---|---|---:|---:|---:|
| [CG06](campaign.html#group=CG06) | Reference portfolio | 0 | $0 | $0 |

- Of 2,219 applications whose final decision changed, failed-offer destination alone reproduced the recorded result for 2,219. [Inspect CG06](campaign.html#group=CG06&app=APP-00000039).

## Reading the results

Each pair holds its 50,000 synthetic applications fixed. Counts across comparisons reuse application IDs. Source settings were checked before comparing portfolios. The study observes proposed offers and modeled loss. Actual acceptance, funding, loss and profit would require outcome data.

## Borderline decisions across the campaign

27,157 of 237,319 near-cutoff application comparisons changed decision. 210,162 kept their original decision. The denominator counts each application once per comparison across three tracked review bands on both sides. Of the 104,492 total changed decisions, 26.0% were in those bands. An application can appear in several comparisons. The separately measured approval-edge window contained 201 application comparisons. It uses actual approvals and looks up to 0.01 percentage point below an approval review band. Of these, 30 also qualified for an in-band count on either side, including 4 in CG02.

[Read the two 60.01% cases and download the scorecard](campaign-insights.html#borderline-insights).
