"""Render the same CDS decision-engine audit for the website and offline reading copy."""
from decimal import Decimal
from html import escape
import json


def dollars(value):
    amount = Decimal(value)
    return f"${amount:,.0f}" if amount == amount.to_integral() else f"${amount:,.2f}"


def render_engine_quality(kit, campaign):
    rep = kit / "reproduction"
    study = json.loads((rep / "audit/cds_rounding_quality.json").read_text(encoding="utf-8"))
    expansion = json.loads((rep / "cg20_interaction_case.json").read_text(encoding="utf-8"))
    cg06, reasons = study["observed"], study["mechanism"]
    fallback = study["sensitivity"]["100"]
    app = study["worked_application"]
    rows = {row["pair"]: row for row in campaign["rows"]}
    deltas = [f"${abs(Decimal(rows[key]['delta_amount'])) / 1000000:,.2f} million" for key in ("CG18", "CG19", "CG20")]
    cap_total = sum(counts["sufficient"] for counts in campaign["cap_by_pair"].values())
    cap_unique = sum(counts["unique"] for counts in campaign["cap_by_pair"].values())
    changed = campaign["mechanism_target"]["changed_decisions"]
    pattern = campaign["examples"]["expansion"]["pattern_count"]
    latest = expansion["substitutions"]
    eligibility = next(s for s in latest if s["challenger_families"] == ["expanded counteroffer eligibility"])
    challenger = max(latest, key=lambda s: len(s["challenger_families"]))

    title = "How well did the CDS decision engine work?"
    html = [f'<section id="engine-quality" tabindex="-1" aria-labelledby="quality-heading"><h2 id="quality-heading">{title}</h2>']
    md = ['<a id="engine-quality"></a>', f"## {title}"]

    def paragraph(text):
        html.append(f"<p>{escape(text)}</p>")
        md.append(text)

    def heading(text):
        html.append(f"<h3>{escape(text)}</h3>")
        md.append(f"### {text}")

    def links(items):
        html.append('<p>'+' · '.join(f'<a href="{escape(url, quote=True)}">{escape(label)}</a>' for label,url in items)+'</p>')
        md.append(' · '.join(f'[{label}]({url})' for label,url in items))

    def application(group, app_id):
        return f"campaign.html#group={group}&app={app_id}"

    paragraph(f"The tested decisions followed the written rules. A review of the same {cg06['applications']:,} simulated applications under two policies shows where one of those rules deserves a second look. In CG06, both policies produced {cg06['baseline_offers']:,} offers. The challenger sent {cg06['failed_counteroffers']:,} failed counteroffers directly to decline. The baseline would have sent those same applications to a reviewer.")

    heading("First change to test — a smaller rounding step")
    html.append('<article class="quality-case" aria-label="One revolving credit application">')
    paragraph(f"One applicant requested {dollars(app['request'])} on a revolving line. The modeled loss limit allowed about {dollars(app['raw_ceiling'])}. The product rounded down in {dollars(app['original_increment'])} steps. That last step put the offer below the smallest amount the policy allowed.")
    measures = [
        ("After standard rounding", app["amount_tests"]["original"]["amount"]),
        ("Minimum viable offer", app["minimum_viable"]),
        ("With a $100 step", app["amount_tests"]["100"]["amount"]),
    ]
    html.append('<dl class="quality-amounts">'+''.join(f'<div><dt>{escape(label)}</dt><dd>{dollars(value)}</dd></div>' for label,value in measures)+'</dl>')
    md.append('| Amount for this application | Dollars |\n| --- | ---: |\n'+'\n'.join('| '+label+' | '+dollars(value)+' |' for label,value in measures))
    paragraph(f"{dollars(app['amount_tests']['100']['amount'])} clears the minimum and stays below the ceiling. The archived challenger declined this application. The smaller step is a proposed test.")
    links([(f"See the recorded decision for {app['application_id']}", application("CG06",app["application_id"]))])
    html.append('</article>')
    paragraph(f"Of the {cg06['failed_counteroffers']:,} failed cases, {reasons['ceiling_below_minimum_before_rounding']:,} already fell below the minimum before rounding. Another {reasons['request_equals_product_minimum']} requested exactly the product minimum, leaving no room for a smaller counteroffer. That leaves {reasons['rounding_below_otherwise_viable_minimum']} cases where rounding erased a viable amount. A second try at $100 increments produced an amount inside all existing limits for {fallback['feasible_applications']} of them.")
    paragraph(f"Those {fallback['feasible_applications']} simulated amounts total {dollars(fallback['hypothetical_principal'])}, with about ${Decimal(fallback['modeled_expected_loss']):,.0f} in modeled expected loss. For the next CDS version, try the smaller step only after ordinary sizing fails. Check that hard stops still hold, every new amount passes the original limits, and every application outside that group keeps its decision and terms.")

    heading("Judge a counteroffer by its amount, too")
    paragraph(f"In the high-balance portfolio, expanding eligibility alone gave one application a {dollars(Decimal(eligibility['approved_cents'])/100)} counteroffer. The complete challenger offered {dollars(Decimal(challenger['approved_cents'])/100)}. For {pattern:,} CG20 applications, eligibility explained the move from review to counteroffer. Matching the actual offer also required the product cap and sizing rules.")
    paragraph(f"More offers can still mean fewer dollars. Expansion added offers in all three portfolios tested. Total proposed lending fell by {deltas[0]} in the reference portfolio and by {deltas[1]} in the near-prime portfolio, and rose by {deltas[2]} in the high-balance portfolio. Before promoting a challenger, compare new offers, lost offers and resized offers in each portfolio, alongside modeled loss.")
    links([("Trace the $17,500 counteroffer", application("CG20",expansion["application"]))])

    heading("Show which rules can explain the same decision")
    paragraph(f"Changing only the product cap reproduced {cap_total:,} of the campaign’s {changed:,} changed decisions, including route and amount. In {cap_unique:,} the cap was the only minimal explanation. The remaining {cap_total-cap_unique:,} had an alternative. For CG04 application 677, either the cap or the requested-payment limits independently moved a $665,360.71 approval to manual review. A future decision log should show both explanations and the observed route. A reviewer can then test which setting to change.")
    links([("Inspect the two routes to review", application("CG04","APP-00000677"))])

    html.append('<details><summary>What the audit establishes and how to repeat it</summary>')
    md.append("### What the audit establishes and how to repeat it")
    paragraph("The archived replay checked the decision, route, resolution and offer amount for 2,000,000 policy-side observations across 20 comparisons. Applications recur across comparisons. The smaller-step experiment covers the failed CG06 counteroffers only. Its exposure and expected loss are modeled. It supplies no observed acceptance, repayment or profit.")
    paragraph("To evaluate the business outcome, record which offers customers accept, which loans fund, and repayment and net loss over a common follow-up period. Record how reviewers resolve referred applications. Funded-loan performance alone cannot tell us how declined applicants would have repaid.")
    paragraph("To repeat the rounding test, extract the complete campaign kit and use the pinned CDS checkout in the run guide. The calculation reads the archived inputs and writes its result to standard output. The verification option compares it with the supplied evidence.")
    links([("Read the reproduction instructions","run-your-own.html#engine-audit-replay"), ("Read the rounding evidence","reproduction/audit/cds_rounding_quality.json"),
           ("Read the calculation source","reproduction/audit/audit_cds_rounding.py"),
           ("Validation and scope","VALIDATION.md")])
    html.append('</details></section>')
    return '\n'.join(html), '\n\n'.join(md)
