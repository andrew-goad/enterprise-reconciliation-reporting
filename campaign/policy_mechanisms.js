/* Explain a matched application using its original measurements and the registered settings.
 * Bundle data is checked by reproduction/audit/build_policy_mechanisms.py.
 * Counteroffer sizing is interpreted only where the source recorded a test.
 */
(function (host) {
  "use strict";
  const tests = [
    ["pd", "approve_max_estimated_pd_proxy", "Modeled default risk", "approval ceiling", "%"],
    ["pd", "counteroffer_max_estimated_pd_proxy", "Modeled default risk", "counteroffer ceiling", "%"],
    ["pd", "decline_min_estimated_pd_proxy", "Modeled default risk", "decline threshold", "%"],
    ["dti", "approve_max_dti", "Debt-to-income ratio", "approval ceiling", "%"],
    ["dti", "decline_min_dti", "Debt-to-income ratio", "decline threshold", "%"],
    ["pti", "product_approve_max_pti", "Requested payment as a share of income", "product approval ceiling", "%"],
    ["pti", "product_decline_min_pti", "Requested payment as a share of income", "product decline threshold", "%"],
    ["requestEL", "product_approve_max_requested_el", "Modeled loss on the requested amount", "product approval ceiling", "$"],
    ["requestEL", "product_decline_min_requested_el", "Modeled loss on the requested amount", "product decline threshold", "$"],
    ["request", "product_max_approved_amount", "Requested amount", "product amount ceiling", "$"]
  ];
  const routes = new Set(["COUNTEROFFER_FEASIBILITY_PASSED","COUNTEROFFER_FEASIBILITY_FAILED_TO_REVIEW","COUNTEROFFER_FEASIBILITY_FAILED_TO_DECLINE"]);
  const number = new Intl.NumberFormat("en-US",{maximumFractionDigits:2});
  const percent = new Intl.NumberFormat("en-US",{style:"percent",maximumFractionDigits:4});
  const money = x => "$" + number.format(Number(x));
  const format = (x,u) => u === "%" ? percent.format(Number(x)) : money(x);
  const decision = s => s.toLowerCase().replaceAll("_"," ");
  function config(g, side, product) {
    const p = g.parameters[side];
    if (!p || !p.products[product]) return null;
    return Object.assign({}, p.global, p.products[product]);
  }
  function crossed(source, before, after) {
    const out = [];
    for (const [metric,field,label,limit,unit] of tests) {
      if (source[metric] == null) continue;
      const value = Number(source[metric]), a = Number(before[field]), b = Number(after[field]);
      const decline = field.includes("decline_min");
      if ((decline ? value >= a : value > a) === (decline ? value >= b : value > b)) continue;
      out.push(label + " was " + format(value, unit) + ". The " + limit + " moved from " +
        format(a, unit) + " to " + format(b,unit) + ".");
    }
    return out;
  }
  function sizing(source, cfg, observed, name) {
    if (!routes.has(observed.resolution)) return null;
    const req = Number(source.request), pti = Number(source.pti);
    const p = Math.min(req, Number(cfg.product_max_approved_amount));
    const payment = pti > 0 ? req * Number(cfg.counteroffer_target_pti) / pti : req;
    const risk = Number(source.pd) * Number(source.lgd);
    const loss = risk > 0 ? Number(cfg.product_approved_el_cap) / risk : p;
    const step = Number(cfg.approved_amount_rounding_increment);
    const fraction = Math.max(Number(cfg.product_min_counteroffer_pct), 1-Number(cfg.product_max_exposure_reduction_pct));
    const floor = Math.max(Number(cfg.product_min_approved_amount), req*fraction);
    const cap = Math.min(p, payment, loss);
    const binding = [[p,"product or request limit"],[payment,"payment limit"],[loss,"modeled-loss limit"]]
      .filter(([ceiling]) => Math.abs(ceiling-cap) < 1e-8).map(([,label]) => label).join(" and ");
    const passed = observed.resolution === "COUNTEROFFER_FEASIBILITY_PASSED";
    // Historical Python verification checks every rounded amount against the source with Decimal.
    // Near an exact increment boundary, describe the recorded result without choosing a side on binary float noise.
    const units = cap/step;
    const close = Math.abs(units - Math.round(units)) <= 1e-10 * Math.max(1, Math.abs(units));
    const rounded = (close ? Math.round(units) : Math.floor(units))*step;
    if (!Number.isFinite(rounded) || !Number.isFinite(floor)) return null;
    const terms = name + " tested a smaller offer. The " + binding + " set the ceiling. ";
    if (passed) return terms + "The recorded offer of " + money(observed.approved) + " met the " + money(floor) + " minimum.";
    if (rounded + 1e-7 < floor) return terms + "The rounded amount of " + money(rounded) + " fell below the " + money(floor) + " minimum. The failed test went to " + decision(cfg.failed_counteroffer_resolution) + ".";
    if (rounded >= req-1e-7) return terms + "The rounded amount did not reduce the request. The failed test went to " + decision(cfg.failed_counteroffer_resolution) + ".";
    return terms + "The archive records a failed test and a final decision of " + decision(observed.outcome) + ".";
  }
  const families = [
    ["product amount limit",["product_max_approved_amount"]],
    ["payment-to-income target",["counteroffer_target_pti"]],
    ["modeled-loss budget",["product_approved_el_cap"]],
    ["minimum viable offer",["product_min_approved_amount","product_min_counteroffer_pct","product_max_exposure_reduction_pct"]],
    ["rounding increment",["approved_amount_rounding_increment"]],
    ["permission to offer less",["counteroffer_allowed_flag"]],
    ["failed-test destination",["failed_counteroffer_resolution"]]
  ];
  // Compare rational values exactly at offer floors and rounding increments.
  function rational(value) {
    const m=String(value).match(/^([-+]?)(\d+)(?:\.(\d+))?(?:[eE]([+-]?\d+))?$/);
    if (!m) throw Error("Invalid numeric input");
    const digits=BigInt((m[1]||"")+m[2]+(m[3]||"")), power=Number(m[4]||0)-(m[3]||"").length;
    return power >= 0 ? [digits*10n**BigInt(power),1n] : [digits,10n**BigInt(-power)];
  }
  const prod=(a,b)=>[a[0]*b[0],a[1]*b[1]], divide=(a,b)=>[a[0]*b[1],a[1]*b[0]];
  const compare=(a,b)=>a[0]*b[1] < b[0]*a[1] ? -1 : (a[0]*b[1] === b[0]*a[1] ? 0 : 1);
  const low=(...values)=>values.reduce((a,b)=>compare(a,b)<=0?a:b);
  const high=(...values)=>values.reduce((a,b)=>compare(a,b)>=0?a:b);
  function sizingTerms(s,p) {
    const req=rational(s.request), pti=rational(s.pti), risk=prod(rational(s.pd),rational(s.lgd));
    const cap=low(req,rational(p.product_max_approved_amount)), red=rational(p.product_max_exposure_reduction_pct);
    const share=high(rational(p.product_min_counteroffer_pct),[red[1]-red[0],red[1]]);
    return [
      cap, pti[0]>0n ? divide(prod(req,rational(p.counteroffer_target_pti)),pti) : req,
      risk[0]>0n ? divide(rational(p.product_approved_el_cap),risk) : null,
      high(rational(p.product_min_approved_amount),prod(req,share)), rational(p.approved_amount_rounding_increment),
      p.counteroffer_allowed_flag,p.failed_counteroffer_resolution
    ];
  }
  function exactOutcome(terms,req) {
    const [p,pti,el,floor,step,allowed,route]=terms;
    const units=divide(low(p,pti,el||p),step);
    const amount=prod([units[0]/units[1],1n],step);
    return allowed && amount[0]>0n && compare(amount,req)<0 && compare(amount,floor)>=0
      ? ["COUNTEROFFER",amount] : [route,route==="DECLINE"?[0n,1n]:null];
  }
  function sameOutcome(a,b) {
    return a[0]===b[0] && ((a[1]===null || b[1]===null) ? a[1]===b[1] : compare(a[1],b[1])===0);
  }
  function settingText(i,c) {
    const k=families[i][1][0];
    if ([0,2,4].includes(i)) return money(c[k]);
    if (i===1) return percent.format(Number(c[k]));
    if (i===3) return money(c.product_min_approved_amount) + " or " +
      percent.format(Math.max(Number(c.product_min_counteroffer_pct),1-Number(c.product_max_exposure_reduction_pct)))+" of the request, whichever is higher";
    if (i===5) return c[k] ? "allowed" : "disabled";
    return decision(c[k]);
  }
  function causalSize(s,base,chall,a,b) {
    if (!routes.has(a.resolution)||!routes.has(b.resolution)) return null;
    const requested=rational(s.request);
    const terms=[sizingTerms(s,base),sizingTerms(s,chall)];
    const archived=o=>[o.outcome,o.approved==null?null:rational(o.approved)];
    const av=archived(a), bv=archived(b);
    if (!sameOutcome(exactOutcome(terms[0],requested),av)||!sameOutcome(exactOutcome(terms[1],requested),bv)) return null;
    if (sameOutcome(av,bv)) return null;
    const changed=families.map(([,keys])=>keys.some(k=>String(base[k])!==String(chall[k])));
    const solutions=[];
    for (let mask=1;mask<128;mask++) {
      if (solutions.some(m=>(mask&m)===m)) continue;
      if (changed.some((yes,i)=>!yes&&(mask&(1<<i)))) continue;
      const selected=terms[0].map((v,i)=>mask&(1<<i)?terms[1][i]:v);
      if (sameOutcome(exactOutcome(selected,requested),bv)) solutions.push(mask);
    }
    if (!solutions.length) return null;
    const keys=["amount","payment","loss","floor","rounding","permission","destination"];
    const sufficientBundles=solutions.map(m=>keys.filter((key,i)=>m&(1<<i)));
    const bundle=m=>families.map(([label],i)=>m&(1<<i)?label+" ("+settingText(i,base)+" to "+settingText(i,chall)+")":null).filter(Boolean).join(" and ");
    const result = b.outcome==="COUNTEROFFER" ? "a "+money(b.approved)+" counteroffer" : decision(b.outcome);
    if (solutions.length===1) return {headline:"With the same applicant already in the smaller-offer test, changing the "+bundle(solutions[0])+" reproduced "+result+".",
      detail:"Holding all other sizing settings at baseline isolates the policy change sufficient for this result.", sufficientBundles};
    return {headline:"More than one setting change could reproduce "+result+" once this request entered the smaller-offer test.",
      detail:solutions.map((m,i)=>"Option "+(i+1)+" changes the "+bundle(m)+".").join(" "), sufficientBundles};
  }
  function explain(group, app) {
    if (!group || !group.parameters || !app || !app.source || !app.baseline || !app.challenger) return null;
    const s = app.source, old = config(group, "baseline", s.product), latest = config(group, "challenger", s.product);
    if (!old || !latest) return null;
    const evidence = crossed(s,old,latest);
    const a=app.baseline, b=app.challenger;
    const first = sizing(s,old,a,"Baseline"), second = sizing(s,latest,b,"The challenger");
    const modeled = causalSize(s,old,latest,a,b);
    if (modeled) return {headline:modeled.headline,detail:modeled.detail+" "+(second||first||""),sufficientBundles:modeled.sufficientBundles};
    const failed = r => r.resolution === "COUNTEROFFER_FEASIBILITY_FAILED_TO_REVIEW" || r.resolution === "COUNTEROFFER_FEASIBILITY_FAILED_TO_DECLINE";
    if (failed(a) && failed(b) && old.failed_counteroffer_resolution !== latest.failed_counteroffer_resolution)
      return {headline:"The offer failed under both rules. The destination for that failed test changed from " + decision(old.failed_counteroffer_resolution) + " to " + decision(latest.failed_counteroffer_resolution) + ".", detail:second};
    if (evidence.length) {
      const rest = evidence.slice(1,2);
      if (first || second) rest.push(second || first);
      if (a.outcome !== b.outcome) {
        const terms = a.approved != null && b.approved != null ? " (" + money(a.approved) + " to " + money(b.approved) + ")" : "";
        rest.push("The recorded decision moved from " + decision(a.outcome) + " to " + decision(b.outcome) + terms + ".");
      } else if (!rest.length) rest.push("Both strategies recorded " + decision(a.outcome) + ". Other rules can also affect the decision.");
      return {headline:evidence[0],detail:rest.join(" ")};
    }
    if (first || second)
      return {headline:first || second, detail:first && second ? second : "Only one side recorded a counteroffer size test. "+ group.policy_context};
    const subject = "Modeled default risk was " + percent.format(Number(s.pd)) + ". The baseline approval ceiling was " +
      percent.format(Number(old.approve_max_estimated_pd_proxy)) + " and the challenger ceiling was " + percent.format(Number(latest.approve_max_estimated_pd_proxy)) + ".";
    return {headline:subject, detail:"The same application stayed on the same side of the measured limits in both strategies. The archived decision was " +
      decision(a.outcome) + " under baseline and " + decision(b.outcome) + " under challenger. The saved measurements do not isolate an upstream cause."};
  }
  host.PolicyMechanisms={explain};
})(typeof window !== "undefined" ? window : globalThis);
