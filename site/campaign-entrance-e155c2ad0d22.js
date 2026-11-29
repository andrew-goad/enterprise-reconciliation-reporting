"use strict";
if (!window.reconciliationEvidence) {
document.getElementById("campaign-load-status").firstChild.textContent = "Campaign data could not load. ";
const retry = document.getElementById("retry-campaign");
retry.hidden = false; retry.addEventListener("click", () => location.reload());
} else {

"use strict";
const saved=window.reconciliationEvidence, groups=saved.summary.groups, byId=new Map(groups.map(g=>[g.id,g])), full=!!window.CampaignDrill;
const $=id=>document.getElementById(id), num=v=>Number(v).toLocaleString("en-US"), signed=v=>(v>0?"+":"")+num(v), usd=v=>Number(v).toLocaleString("en-US",{style:"currency",currency:"USD"}), percent=v=>(v*100).toLocaleString("en-US",{maximumFractionDigits:4})+"%";
const CATS=["APPROVE","COUNTEROFFER","MANUAL_REVIEW","DECLINE"], category={APPROVE:"Approve",COUNTEROFFER:"Counteroffer",MANUAL_REVIEW:"Manual review",DECLINE:"Decline"};
const FIELDS={outcome:"Final decision",approved:"Offered amount",approvedEL:"Modeled loss on offered terms",payment:"Estimated monthly payment",pti:"Payment-to-income ratio",primary:"Primary reason",secondary:"Secondary reason",tertiary:"Tertiary reason",path:"Decision path",resolution:"Decision resolution source"};
const RAW={outcome:"decision_outcome",approved:"approved_amount",approvedEL:"approved_expected_loss_amount",payment:"approved_monthly_payment_proxy",pti:"approved_payment_to_income_ratio",primary:"primary_reason_code",secondary:"secondary_reason_code",tertiary:"tertiary_reason_code",path:"decision_path",resolution:"decision_resolution_source"};
const PROFILES={product:"Product",band:"Credit band",score:"Credit score",income:"Annual income",dti:"Debt-to-income ratio",request:"Requested amount",payment:"Requested monthly payment",pti:"Requested payment-to-income ratio",pd:"Modeled default probability",lgd:"Modeled loss given default",requestEL:"Modeled loss on requested terms"};
const human=v=>String(v).toLowerCase().replaceAll("_"," ").replace(/(^|\s)(pd|lgd|pti|dti|heloc|apr|v2|v1)(?=\s|$)/g,(_,s,w)=>s+w.toUpperCase()).replace(/^./,s=>s.toUpperCase());
function el(tag,txt,cls){const v=document.createElement(tag);if(txt!==undefined)v.textContent=txt;if(cls)v.className=cls;return v}
function btn(txt,on,cls){const b=el("button",txt,cls);b.type="button";b.onclick=on;return b}
function addOption(sel,v,t){sel.add(new Option(t,v))}
function jump(id){const n=$(id);n.scrollIntoView({block:"start"});if(n.hasAttribute("tabindex"))n.focus({preventScroll:true});$("menu").open=false}
function val(k,v,source=false){if(v===null||v===undefined||v==="")return "—";if(k==="outcome")return category[v]||human(v);
 if(["approved","approvedEL","payment","income","request","requestEL"].includes(k))return usd(v);if(["pti","pd","lgd","dti"].includes(k))return percent(v);if(k==="score")return String(v);return human(v)}
let current="CG02", selectedCell=null, record=null, listToken=0, recordToken=0, page=1, pages=0, lastResult=null;
function group(){return byId.get(current)}
function story(){return saved.narratives[current]}
function tracedCase(button,id,prefix){button.textContent=prefix+" "+id;button.onclick=()=>showRecord(id,true,true)}
function labelReason(code){return saved.phrases[code]|| (code?human(code):"no primary reason recorded")}
const replayMaps=new Map();
function applicationDriver(groupId,appId){
 const driver=saved.drivers.groups[groupId];
 if(!replayMaps.has(groupId)){
  const bytes=Uint8Array.from(atob(driver.app_codes),c=>c.charCodeAt(0));
  replayMaps.set(groupId,new DataView(bytes.buffer));
 }
 const offset=2*(Number(appId.slice(4))-1);
 return driver.rules[replayMaps.get(groupId).getUint16(offset,true)];
}
function openPolicyApplication(id){
 const r=saved.cases[current][id];
 selectedCell=[r.baseline.outcome,r.challenger.outcome];
 setOptions("transition",null,...selectedCell);page=1;clearRecord();renderCell();address(id);
 if(full)loadList(false);
 showRecord(id,true);
}
function renderDriverSummary(level,evidence){
 $(level+"-driver-head").textContent=evidence.headline;
 $(level+"-driver-detail").textContent=evidence.detail;
 $(level+"-driver-scope").textContent=evidence.scope||saved.drivers.groups[current].scope||"";
 const patterns=evidence.patterns;
 $(level+"-driver-distribution").hidden=!patterns.length;
 const rows=patterns.map(pattern=>{
  const row=el("li");
  row.append(el("span",pattern.label),el("strong",num(pattern.count)));
  if(pattern.example)row.append(btn("Trace "+pattern.example,()=>openPolicyApplication(pattern.example),"control-cue"));
  return row
 });
 $(level+"-driver-patterns").replaceChildren(...rows.slice(0,3));
 const more=$(level+"-driver-more");
 more.open=false;more.hidden=rows.length<=3;
 more.querySelector("summary").textContent="Show all "+num(rows.length)+" rule patterns";
 more.querySelector("ul").replaceChildren(...rows.slice(3));
}
const settingNames={amount:"Product amount limit",payment:"Payment target",loss:"Modeled loss limit",floor:"Smallest permitted offer",rounding:"Rounding increment",permission:"Permission to counteroffer",destination:"Destination of an unsuccessful counteroffer"};
function showSizingPatterns(level,evidence){
 const panel=$(level+"-sizing"), sizes=evidence.sizing_attribution;
 panel.replaceChildren();
 if(!sizes)return;
 const tested=sizes.both_tested+sizes.baseline_only+sizes.challenger_only;
 if(!tested)return;
 panel.append(el("h5","What set the counteroffer amount?"));
 if(!sizes.both_tested){
  const counts=[];
  if(sizes.baseline_only)counts.push(num(sizes.baseline_only)+" under the baseline only");
  if(sizes.challenger_only)counts.push(num(sizes.challenger_only)+" under the challenger only");
  panel.append(el("p","Counteroffer sizing was reached by "+counts.join(" and ")+"."));
  return
 }
 panel.append(el("p","Both policies tested a counteroffer for "+num(sizes.both_tested)+" applications. The result or offer amount changed for "+num(sizes.changed)+"."));
 if(!sizes.patterns.length)return;
 const list=el("ul",undefined,"cell-fields");
 for(const pattern of sizes.patterns){
  const alternatives=pattern.sufficient_bundles.map(bundle=>bundle.map(code=>settingNames[code]).join(" + "));
  const row=el("li"), desc=el("span");
  desc.append(document.createTextNode(alternatives.join(" or ")));
  if(pattern.example){
   desc.append(document.createElement("br"),btn("Trace "+pattern.example,()=>openPolicyApplication(pattern.example),"control-cue"));
  }
  row.append(desc,el("strong",num(pattern.applications)));list.append(row);
 }
 panel.append(el("p","Each row counts applications for which the listed change, or combination of changes, reproduced the challenger’s decision and amount. Where two alternatives appear, either was sufficient."),list);
}
function reasonSettings(masks){
 return masks.map(mask=>saved.residual.policy_family_bits.filter((_,i)=>mask&(1<<i)).join(" and "));
}
function showResiduals(level,residual,decision=null){
 const area=$(level+"-residual");area.replaceChildren();area.hidden=!residual?.n;
 if(area.hidden)return;
 const text=num(residual.n)+" applications kept the same decision and amount while another recorded field changed.";
 const route=residual.routes_changed;
 area.append(el("p",text+" The decision path changed for "+num(route)+". For "+num(residual.n-route)+", the recorded reasons changed with the same decision path."));
 const patterns=residual.family_patterns, first=patterns[0], choices=reasonSettings(first.masks);
 const setting=choices.length===1?"changing only the "+choices[0]:"changing either of these alternatives — "+choices.join(" OR ");
 area.append(el("p","For "+num(first.count)+" of these "+num(residual.n)+" applications, "+setting+" reproduced the challenger’s route, amount and all three recorded reasons."));
 if(patterns.length>1){
  const details=el("details",undefined,"policy-method"), list=el("ul",undefined,"cell-fields");
  details.append(el("summary","See all "+num(patterns.length)+" explanations for these cases"),list);
  for(const pattern of patterns){
   const li=el("li"), description=el("span",reasonSettings(pattern.masks).join(" OR "));
   if(pattern.example)description.append(document.createElement("br"),btn("Trace "+pattern.example,()=>openPolicyApplication(pattern.example),"control-cue"));
   li.append(description,el("strong",num(pattern.count)));list.append(li);
  }
  area.append(details);
 }
 const id=current==="CG02"&&(!decision||decision==="COUNTEROFFER")?"APP-00000636":residual.example;
 if(id)area.append(btn("See the recorded reasons for "+id,()=>openPolicyApplication(id),"control-cue"));
}
function showPolicyEvidence(level,evidence){
 $(level+"-policy-head").textContent=evidence.headline;
 $(level+"-policy-detail").textContent=evidence.detail;
}
const rate=v=>(Number(v)*100).toLocaleString("en-US",{maximumFractionDigits:4})+"%";
function renderGrowthCell(){
 const g=saved.growth, all=g.minimal_changes_for_approval_by_reason, single=all.risk.default_risk_ceiling;
 const risk=g.baseline_reason_counts.risk, oldNew=g.policy.default_risk_ceilings.map(rate);
 const dti=g.policy.debt_to_income_ceilings.map(rate);
 $("cell-policy-head").textContent="The growth policy would approve the full request at a higher estimated risk of default. Raising that ceiling from "+oldNew[0]+" to "+oldNew[1]+" was enough for "+num(single)+" of the "+num(risk)+" applicants whose original counteroffer cited risk.";
 $("cell-policy-detail").textContent="The other "+num(risk-single)+" in that risk group also needed a change to the debt-to-income limit, the maximum loan amount for their product, or both. Another "+num(all.affordability.default_risk_ceiling)+" applicants qualified with the risk change alone even though their old counteroffer cited affordability.";
 const additional=all.risk;
 $("growth-overlap").textContent="Within those "+num(risk-single)+", "+num(additional["default_risk_ceiling + debt_to_income_ceiling"])+" also needed the debt-to-income limit to rise from "+dti[0]+" to "+dti[1]+", "+num(additional["default_risk_ceiling + product_amount_ceiling"])+" also needed the product’s loan limit to rise, and "+num(additional["default_risk_ceiling + debt_to_income_ceiling + product_amount_ceiling"])+" needed both. The counts below cover all "+num(g.counteroffer_to_approve)+" approvals, across every recorded reason.";
 const labels=[
  ["default_risk_ceiling","Default-risk ceiling alone"],
  ["product_amount_ceiling","Product loan limit alone"],
  ["default_risk_ceiling + debt_to_income_ceiling","Default risk and debt-to-income"],
  ["default_risk_ceiling + product_amount_ceiling","Default risk and product limit"],
  ["debt_to_income_ceiling + product_amount_ceiling","Debt-to-income and product limit"],
  ["default_risk_ceiling + debt_to_income_ceiling + product_amount_ceiling","All three limits"]
 ];
 $("growth-counts").replaceChildren(...labels.map(([key,label])=>{
  const total=Object.values(all).reduce((sum,counts)=>sum+(counts[key]||0),0);
  const li=el("li");li.append(el("span",label),el("strong",num(total)));return li
 }));
 const affordability=g.original_counteroffer_sizing_limit_by_reason.affordability["payment target"];
 $("growth-affordability").textContent="All "+num(affordability)+" counteroffers labeled “affordability” illustrate a distinction. Estimated default risk had sent those requests into counteroffer sizing. The monthly payment target then limited how much the baseline offered.";
 $("growth-method").textContent="We replayed both full-approval rules on the same applications, then changed individual limits and combinations in the baseline. Each limit includes its associated review band: an applicant close to a cutoff can still be sent to review. The table gives the smallest combination that produced a full approval for each applicant.";
 $("growth-sql").href=g.sources.clean_approval;
}
function growthApplication(r){
 const g=saved.growth, x=g.examples[r.applicationId];
 if(!x)return null;
 const [oldRisk,newRisk]=g.policy.default_risk_ceilings.map(rate);
 const [oldCap,newCap]=g.policy.product_amount_ceilings[x.product].map(usd);
 const b=x.baseline_counteroffer, request=usd(x.requested_amount);
 if(x.minimal_policy_changes_sufficient_for_full_approval.join("")==="product_amount_ceiling"){
  return {headline:"Raising the "+human(x.product).toLowerCase()+" limit alone allowed the full "+request+" request.",
   detail:"The request exceeded the baseline product limit of "+oldCap+" and fit under the challenger’s "+newCap+" limit. The baseline offered "+usd(x.baseline_offer)+". The challenger approved "+usd(x.growth_offer)+"."};
 }
 if(x.minimal_policy_changes_sufficient_for_full_approval.join("")!=="default_risk_ceiling"||
    !b.binding_limit.some(limit=>["request or product cap","payment target"].includes(limit)))return null;
 const headline="This applicant’s estimated default risk was "+rate(x.estimated_default_probability)+". It exceeded the baseline’s "+oldRisk+" ceiling and cleared the challenger’s "+newRisk+" ceiling.";
 const sized=b.binding_limit.includes("payment target");
 const detail=sized?"Risk sent the application to counteroffer sizing. The payment target limited that offer to "+usd(x.baseline_offer)+", so the baseline recorded “affordability.” Changing only the risk ceiling and its review band was enough to approve the full "+request+".":"Risk sent the request into counteroffer sizing, where the baseline rounded down to "+usd(x.baseline_offer)+" in "+usd(b.increment)+" increments. Changing only the risk ceiling and its review band allowed direct approval of the full "+request+".";
 return {headline,detail};
}
function showAudit(g,n){
 const a=saved.audit[g.id],driver=a.driver,ctrl=a.unchanged;
 const policy=saved.mechanisms.groups[g.id];
 renderDriverSummary("portfolio",saved.drivers.groups[g.id].portfolio);
 showPolicyEvidence("portfolio",policy.portfolio);
 showSizingPatterns("portfolio",policy.portfolio);
 showResiduals("portfolio",saved.residual.groups[g.id]);
 $("portfolio-policy-context").textContent=policy.policy_context;
 $("portfolio-policy-scope").textContent=policy.scope;
 $("portfolio-policy-method").open=false;
 const growthLink=$("growth-transition");
 growthLink.hidden=g.id!=="CG02";
 $("growth-portfolio").hidden=growthLink.hidden;
 if(!growthLink.hidden){
  const risk=saved.growth.minimal_changes_for_approval_by_reason.risk.default_risk_ceiling;
  $("growth-portfolio").textContent="For example, "+num(risk)+" applicants whose counteroffer cited risk qualified for the full amount when only the default-risk ceiling and its review band changed.";
  growthLink.textContent="Why did "+num(g.transitions.COUNTEROFFER.APPROVE)+" counteroffers become approvals?";
  growthLink.onclick=()=>selectCell("COUNTEROFFER","APPROVE");
  $("portfolio-driver-distribution").before($("growth-portfolio"),growthLink);
 }
 $("story-heading").textContent=n.headline;
 $("story").textContent=[n.movement,n.exposure].filter(Boolean).join(" ");
 $("more-story").textContent=n.concentration;
 $("principal-bridge").textContent=a.principal_bridge.explanation;
 $("reason-pattern").textContent=a.recorded_explanation;
 $("control-explanation").textContent=a.unchanged_explanation;
 tracedCase($("driver-example"),driver.app_id,"Trace");
 tracedCase($("control-example"),ctrl.app_id,"Unchanged outputs ·");
 $("amount-example").hidden=!ctrl.amount_app_id;
 if(ctrl.amount_app_id)tracedCase($("amount-example"),ctrl.amount_app_id,"Changed amount ·");
 tracedCase($("story-example"),n.example.id,"Inspect");
 const isRule=g.id==="CG06", hasSizing=g.id==="CG18";
 $("rule-proof").hidden=!isRule;
 $("size-proof").hidden=!hasSizing;
 if(hasSizing)renderSizing();
 if(isRule)renderRule();
}
const expectedChanges=Uint8Array.from(atob(saved.rule.expected_change_mask.payload),c=>c.charCodeAt(0));
function expectedCG06(id){
 const i=Number(id.slice(4))-1;
 return (expectedChanges[Math.floor(i/8)] & (1<<(i%8)))!==0;
}
function renderRule(){
 const result=saved.rule,t=result.counts,ex=result.examples.expected_change;
 $("proof-question").textContent="The new rule sends an application to decline when no viable counteroffer can be made. We first used the original applications and the policy settings to predict exactly which decisions should change. Only then did we compare the archived outcomes.";
 const cells=[["Expected moves",t.expected_change],["Moved as expected",t.expected_and_observed],["Missed moves",t.expected_but_missing],["Unexpected moves",t.unexpected_change+t.wrong_transition]];
 $("rule-counts").replaceChildren(...cells.map(([label,count])=>{const row=el("div");row.append(el("dt",label),el("dd",num(count)));return row}));
 const failure=result.failed_cohort, patterns=failure.joint_combinations,loss=patterns["expected loss cap | minimum viable offer"],payment=patterns["payment target | minimum viable offer"],same=patterns["request or product cap | below requested amount"];
 $("proof-cause").textContent="Why did the counteroffers fail? In "+num(loss)+" of the "+num(failure.denominator)+" cases ("+(100*loss/failure.denominator).toFixed(1)+"%), the modeled-loss limit pushed the offer below the minimum. The payment limit did the same in "+num(payment)+" cases. The other "+num(same)+" proposed the full amount requested, so a smaller counteroffer was unavailable.";
 $("proof-scope").textContent="All "+num(t.unchanged_as_expected)+" other applications kept their expected decision category under this rule change. No one gained or lost an offer.";
 const swap=saved.swap,missing=Object.keys(swap.detected).find(k=>swap.detected[k]==="expected_but_missing"),extra=Object.keys(swap.detected).find(k=>swap.detected[k]==="unexpected_change");
 $("swap-text").textContent="Yes. In a deliberately altered copy, we exchanged the challenger outcomes for "+missing+" and "+extra+". The total number of declines, every cell in the decision matrix, and the number of offers were unchanged.";
 $("swap-explained").textContent="Comparing the altered decisions with the expected result for each applicant caught both errors. "+missing+" was due a decline but stayed in review. "+extra+" was due to stay in review but received the decline. The following links open the original records.";
 tracedCase($("swap-before"),missing,"Original");
 tracedCase($("swap-after"),extra,"Original");
 const worked=el("p","For "+ex.application_id+", the maximum within the modeled loss limit rounded down to "+usd(ex.test.rounded_ceiling)+". The offer needed to reach "+usd(ex.test.minimum_viable)+". Both policies rejected the proposed terms. Only the challenger turned that failed offer into an automatic decline.");
 const method=el("p","We applied the five product policies to all "+num(t.applications)+" input records. Of "+num(t.counteroffers_tested)+" proposed counteroffers, "+num(t.feasible_counteroffers)+" passed their feasibility checks. The other "+num(t.expected_change)+" identified the expected review-to-decline group. This checks the effect of changing one routing rule. The baseline’s other underwriting decisions require their own tests.");
 const sources=el("p",undefined,"sources");
 [["Written rule",result.sources.written_rule],["Archived policy settings",result.sources.parameter_cards],["Input applications",result.sources.original_applications]].forEach(([label,href],i)=>{if(i)sources.append(document.createTextNode(" · "));const link=el("a",label);link.href=href;sources.append(link)});
 $("proof-method").replaceChildren(method,worked,el("p",result.provenance,"small"),sources);
}
function renderSizing(){
 const x=saved.sizing.CG18.featured,b=x.baseline,c=x.challenger;
 $("size-explanation").textContent="The challenger recorded an affordability adjustment on this "+usd(x.requested)+" request. Recalculating the offer shows which limit mattered. The cap on modeled loss set the maximum offer under both policies.";
 const terms=[
  ["Limit from estimated payment",usd(b.payment_cap_amount),usd(c.payment_cap_amount)],
  ["Limit from modeled loss",usd(b.loss_cap_amount),usd(c.loss_cap_amount)],
  ["Offer after rounding down",usd(b.rounded),usd(c.rounded)],
  ["Smallest offer the policy allowed",usd(b.floor),usd(c.floor)],
 ];
 const rows=terms.map(([label,v,w])=>{const tr=el("tr");tr.append(el("th",label),el("td",v),el("td",w));return tr});
 $("size-terms").replaceChildren(...rows);
 $("size-decision").textContent="The baseline required at least "+num(b.floor_pct)+"% of the request, so its candidate fell short. The challenger accepted "+num(c.floor_pct)+"%. Its smaller candidate cleared that minimum by "+usd(c.margin)+".";
 const group=saved.sizing.CG18,sets=group.risk_sets,totals=group.totals;
 if(totals.gain_new_offer_below_former_floor!==undefined){
  $("size-decision").textContent+=" Across the portfolio, "+num(totals.gain_new_offer_below_former_floor)+" of "+num(byId.get("CG18").gained)+" applicants who gained an offer had a candidate tested by both policies and received an offer below the old minimum.";
 }
 $("size-scope").textContent="Sizing checks covered "+num(sets.baseline.recorded_as_tested)+" baseline and "+num(sets.challenger.recorded_as_tested)+" challenger cases recorded as reaching this test. The independently calculated result and offer amount agreed in every one. Whether the right applications reached that step is a separate audit question.";
 tracedCase($("size-example"),x.application,"See both decisions for");
}
function query(){return new URLSearchParams(location.hash.slice(1))}
function address(id,replace=false){
 const q=new URLSearchParams({group:current});
 if(id)q.set("app",id);
 if(selectedCell)q.set("cell",selectedCell.join("/"));
 if(full){
  q.set("filter",$("filter").value);
  if($("filter").value==="field")q.set("field",$("field").value);
  if($("filter").value==="transition"){q.set("from",$("from").value);q.set("to",$("to").value)}
  if($("filter").value==="borderline")for(const [key,val] of Object.entries(CampaignBorderline.options()))if(val!=="all"&&val!=="either"&&val!=="inside")q.set(key,val);
  if(page>1)q.set("page",page);
 }
 const next="#"+q.toString();if(location.hash!==next){try{history[replace?"replaceState":"pushState"](null,"",next)}catch{location.hash=q.toString()}}}
function setOptions(flt,field,from,to){$("filter").value=Array.from($("filter").options).some(x=>x.value===flt)?flt:"decision";$("field").value=field in FIELDS?field:"outcome";$("from").value=CATS.includes(from)?from:"MANUAL_REVIEW";$("to").value=CATS.includes(to)?to:"APPROVE";showFilterControls()}
function showFilterControls(){
 const f=$("filter").value;
 $("border-controls").hidden=f!=="borderline"||!full;
 if(f==="borderline"&&full)CampaignBorderline.renderControls(current,id=>showRecord(id,true,true));
 $("field-wrap").hidden=f!=="field";$("from-wrap").hidden=$("to-wrap").hidden=f!=="transition";
}
function validPair(pair){return pair?.length===2&&pair.every(v=>CATS.includes(v))}
function defaultCell(n){
 return current==="CG02"?["COUNTEROFFER","MANUAL_REVIEW"]:[n.primary_transition.from,n.primary_transition.to];
}
function renderCell(){
 const [from,to]=selectedCell, cell=saved.decisionGroups[current][from][to];
 window.BorderlineNarratives?.cell(current,from,to,$("border-cell-note"));
 for(const td of $("matrix").querySelectorAll("[data-cells]")){
  const active=td.dataset.cells===from+"/"+to;td.classList.toggle("selected",active);
  td.querySelector("button").setAttribute("aria-pressed",String(active));
 }
 $("cell-link").href="#"+new URLSearchParams({group:current,filter:"transition",from,to}).toString();
 $("cell-label").textContent=current+" · Selected decision group";
 $("cell-heading").textContent=category[from]+" to "+category[to];
 $("cell-scope").textContent=cell.narrative.scope;
 $("cell-content").hidden=!cell.count;
 const growthCell=current==="CG02"&&from==="COUNTEROFFER"&&to==="APPROVE";
 $("growth-breakdown").hidden=!growthCell;
 $("growth-breakdown").open=false;
 $("cell-measured").open=growthCell;
 const header=$("cell-policy-head"), detail=$("cell-policy-detail");
 if(growthCell)$("cell-driver-reading").before(header,detail);
 else $("cell-measured").querySelector("summary").after(header,detail);
 renderDriverSummary("cell",saved.drivers.groups[current].cells[from][to]);
 if(!cell.count)return;
 if(growthCell)renderGrowthCell();
 else showPolicyEvidence("cell",saved.mechanisms.groups[current].cells[from][to]);
 showSizingPatterns("cell",saved.mechanisms.groups[current].cells[from][to]);
 showResiduals("cell",from===to?saved.residual.groups[current].cells[from]:null,from);
 $("cell-terms").textContent=cell.narrative.terms;
 $("cell-reasons").textContent=cell.narrative.reasons;
 $("cell-product").textContent=cell.narrative.product;
 $("cell-list").hidden=!full;
 $("cell-list").textContent="Browse "+num(cell.count)+" matching "+(cell.count===1?"application":"applications");
 $("cell-list").onclick=()=>selectCell(from,to,"applications");
 $("cell-example").textContent="Inspect "+cell.example_id;
 $("cell-example").onclick=()=>selectCell(from,to,"record");
 const patterns=cell.reason_patterns.slice(0,3);
 $("cell-pattern-note").textContent=patterns.length<cell.pattern_count?"The three most frequent of "+num(cell.pattern_count)+" recorded reason combinations in this group.":"All "+num(cell.pattern_count)+" recorded reason "+(cell.pattern_count===1?"combination":"combinations")+" in this group.";
 $("cell-patterns").replaceChildren(...patterns.map(item=>{
  const tr=el("tr"), baseline=el("td",labelReason(item.baseline));
  const trace=btn("Inspect "+item.app_id,()=>showRecord(item.app_id,true,true),"control-cue");
  trace.setAttribute("aria-label","Inspect example application "+item.app_id);
  baseline.append(document.createElement("br"),trace);
  tr.append(baseline,el("td",labelReason(item.challenger)),el("td",num(item.count),"num"));return tr
 }));
 $("cell-principal").replaceChildren(...[["Baseline",cell.baseline_cents],["Challenger",cell.challenger_cents],["Change",cell.delta_cents]].map(([label,cents])=>{
  const li=el("li");li.append(el("span",label),el("strong",usd(cents/100)));return li
 }));
 $("cell-field-unit").textContent="Each count uses the "+num(cell.count)+" applications in this decision group. An application can change in more than one field.";
 $("cell-fields").replaceChildren(...Object.entries(FIELDS).map(([key,label])=>{
  const li=el("li");li.append(el("span",label),el("strong",num(cell.field_counts[RAW[key]])));return li
 }));
}
function selectCell(from,to,destination="cell-story"){
 selectedCell=[from,to];setOptions("transition",null,from,to);page=1;clearRecord();renderCell();
 $("cell-field-detail").open=false;
 const cell=saved.decisionGroups[current][from][to];
 address(destination==="record"?cell.example_id:null);
 if(full)loadList(false);
 if(cell.example_id)showRecord(cell.example_id,destination==="record");
 if(destination!=="record")jump(destination);
}
function applyFilter(f,options={}){
 if(f==="transition"){selectCell(options.from,options.to);return}
 if(!full){jump("record");return}
 setOptions(f,options.field,options.from,options.to);page=1;clearRecord();address(null);jump("applications");loadList(true);
}
function showPortfolio(){const g=group(),n=story();
 document.getElementById("cds-comparison").hash=g.id;
 window.BorderlineNarratives?.portfolio(current,$("border-portfolio-note"));
 for(const link of document.querySelectorAll(".border-open"))link.href=(full?"":"https://andrew-goad.github.io/enterprise-reconciliation-reporting/campaign.html")+"#group="+encodeURIComponent(g.id)+"&filter=borderline";
$("reset").hidden=g.id==="CG02";$("pair-heading").textContent=g.name;$("choose-scope").textContent=num(g.matched)+" matched applications · "+g.baseline_run+" and "+g.challenger_run;
 $("pair-source").textContent=g.id+" · "+human(g.scenario)+" · Source "+g.source_run+" · "+g.baseline_run+" and "+g.challenger_run;
 $("field-bars").replaceChildren(...Object.entries(FIELDS).map(([k,label])=>{const count=g.field_counts[RAW[k]],li=el("li"),b=btn("",()=>applyFilter("field",{field:k}));b.disabled=!full;b.setAttribute("aria-label",label+", "+num(count)+" changed applications");b.append(el("span",label),el("strong",num(count)));const track=el("span",undefined,"line"),fill=el("span",undefined,"fill");fill.style.width=100*count/g.matched+"%";track.append(fill);track.setAttribute("aria-hidden","true");b.append(track);li.append(b);return li}));
 const moneyDelta=v=>(Number(v)>0?"+":"")+usd(v);
 $("amounts").replaceChildren(...[["Simulated offers",num(g.baseline_offers),num(g.challenger_offers),signed(g.net)],["Total offered amount",usd(g.baseline_amount),usd(g.challenger_amount),moneyDelta(g.delta_amount)],["Modeled loss on offers",usd(g.baseline_expected_loss),usd(g.challenger_expected_loss),moneyDelta(g.delta_expected_loss)]].map(values=>{const tr=el("tr");values.forEach((v,i)=>tr.append(el("td",v,i?"num":"")));return tr}));
 const cards=[["Final decision changed",g.decision_changed,"decision"],["Gained an offer",g.gained,"gained"],["Lost an offer",g.lost,"lost"],["Any policy output changed",g.any_output_changed,"any"]];
 $("kpis").replaceChildren(...cards.map(([label,n,metric])=>{const b=btn("",()=>applyFilter(metric));b.append(el("strong",num(n)),el("span",label));if(!full)b.disabled=true;return b}));
 showAudit(g,n);
 $("story-transition").onclick=()=>applyFilter("transition",n.primary_transition);
 $("terms-note").textContent=num(g.baseline_offers)+" baseline offers and "+num(g.challenger_offers)+" challenger offers. Net change "+signed(g.net)+".";
 const metrics=[["Inspect any output change","any"],["Inspect offer membership","offer"],["Compare one field","field"]];$("metric-buttons").replaceChildren(...metrics.map(([name,f])=>{const b=btn(name,()=>applyFilter(f,{field:"approved"}));b.disabled=!full;return b}));
 const head=el("tr");head.append(el("th","Baseline ↓"));CATS.forEach(c=>{const h=el("th",category[c]);h.scope="col";head.append(h)});$("matrix").tHead.replaceChildren(head);
 const rows=CATS.map(a=>{const tr=el("tr"),rh=el("th",category[a]);rh.scope="row";tr.append(rh);for(const b of CATS){const v=g.transitions[a][b],td=el("td");td.dataset.cells=a+"/"+b;td.classList.toggle("diagonal",a===b);
 const button=btn(num(v),()=>applyFilter("transition",{from:a,to:b}));button.setAttribute("aria-label",category[a]+" to "+category[b]+", "+num(v)+" applications");button.classList.toggle("zero",v===0);td.append(button);tr.append(td)}return tr});$("matrix").tBodies[0].replaceChildren(...rows);
 renderCell();
 $("all-pairs").replaceChildren(...groups.map(row=>{const tr=el("tr");tr.classList.toggle("picked",row.id===current);const td=el("td");td.append(btn(row.id+" · "+row.name,()=>{chooseGroup(row.id);$("browse-all").open=false;jump("portfolio")}));tr.append(td);[row.decision_changed,row.gained,row.lost,signed(row.net)].forEach(x=>tr.append(el("td",typeof x==="number"?num(x):x,"num")));return tr}));
 const high=groups.reduce((a,b)=>a.decision_changed>=b.decision_changed?a:b), plus=groups.reduce((a,b)=>a.net>=b.net?a:b),minus=groups.reduce((a,b)=>a.net<=b.net?a:b);
 $("leaders").textContent=high.id+" recorded the most final decision changes ("+num(high.decision_changed)+"). Net offers ranged from "+signed(minus.net)+" in "+minus.id+" to "+signed(plus.net)+" in "+plus.id+".";
 showFilterControls()}
function clearRecord(){record=null;recordToken++;$("record").hidden=true;$("search-message").textContent="";$("list").querySelectorAll("tr").forEach(tr=>tr.classList.remove("picked"))}
const residualMaps=new Map();
function shortReason(code){
 return human(code.replace(/^(POLICY_STOP|MANUAL_REVIEW|COUNTEROFFER)_/,""));
}
const policyParameterNames={
 approve_max_estimated_pd_proxy:"Estimated default risk ceiling for full approval",counteroffer_max_estimated_pd_proxy:"Estimated default risk ceiling for a counteroffer",review_max_estimated_pd_proxy:"Estimated default risk ceiling for review",decline_min_estimated_pd_proxy:"Estimated default risk threshold for decline",
 approve_max_dti:"Debt-to-income ceiling for approval",review_max_dti:"Debt-to-income ceiling for review",decline_min_dti:"Debt-to-income threshold for decline",product_approved_el_cap:"Modeled loss limit when sizing an offer",
 product_max_approved_amount:"Maximum loan amount",counteroffer_target_pti:"Payment-to-income target for a counteroffer",product_approve_max_pti:"Payment-to-income ceiling for approval",product_review_max_pti:"Payment-to-income ceiling for review",product_decline_min_pti:"Payment-to-income threshold for decline",
 product_min_counteroffer_pct:"Minimum counteroffer as a share of the request",product_max_exposure_reduction_pct:"Maximum reduction from the request",product_approve_max_requested_el:"Requested loss ceiling for approval",product_review_max_requested_el:"Requested loss ceiling for review",product_decline_min_requested_el:"Requested loss threshold for decline",
 failed_counteroffer_resolution:"Destination of a failed counteroffer",aggressive_counteroffer_expansion_enabled:"Expanded counteroffer eligibility",severe_requested_structure_counteroffer_override_enabled:"Allow counteroffers on severe requested terms",exposure_extreme_counteroffer_override_enabled:"Allow counteroffers on extreme exposure",exposure_policy_stop_counteroffer_override_enabled:"Allow counteroffers after an exposure stop",requested_pti_decline_counteroffer_override_enabled:"Allow counteroffers after a requested-payment decline",requested_el_decline_counteroffer_override_enabled:"Allow counteroffers after a requested-loss decline"
};
function settingValue(field,value){
 if(typeof value==="boolean")return value?"Enabled":"Disabled";
 if(typeof value==="string")return human(value);
 if(/_amount|_el(?:_|$)/.test(field))return usd(value);
 return rate(value);
}
function showRuleParameters(r,rule){
 const panel=$("app-settings");
 panel.open=false;
 const bundles=rule.minimal_setting_sets||[];
 const families=[...new Set(bundles.flat())];
 panel.hidden=!families.length;
 if(panel.hidden)return;
 const parameters=saved.drivers.groups[current].changed_parameters_by_family;
 const settings=families.flatMap(family=>parameters[family]||[]).filter(row=>!row.product||row.product===r.source.product);
 const grouped=bundles.map(bundle=>bundle.join(" and ")).join(" OR ");
 $("app-family").textContent="The smallest sufficient setting changes for this outcome were "+grouped+". Each tested family changes its related settings together. Rows below show which values differed for this product.";
 $("app-settings-rows").replaceChildren(...settings.map(row=>{
  const tr=el("tr");tr.append(el("th",policyParameterNames[row.field]||human(row.field)),el("td",settingValue(row.field,row.baseline)),el("td",settingValue(row.field,row.challenger)));return tr;
 }));
}
function rankEvidence(r){
 const panel=$("app-ranked-reasons");
 panel.open=false;
 if(!residualMaps.has(current))residualMaps.set(current,new Map(saved.residual.groups[current].records));
 const code=residualMaps.get(current).get(Number(r.applicationId.slice(4)));
 panel.hidden=code===undefined;
 const tested=$("ranking-policy-test");tested.hidden=panel.hidden;
 if(panel.hidden)return;
 const trace=saved.residual.traces[code];
 const alternatives=reasonSettings(trace.sufficient_family_masks);
 if(alternatives.length===1)tested.textContent="In a policy replay, changing only the "+alternatives[0]+" reproduced the challenger’s route, amount and all three recorded reasons.";
 else tested.textContent="Several policy changes could reproduce the challenger’s route, amount and three recorded reasons. The smallest sufficient alternatives were "+alternatives.map(item=>"("+item+")").join(" or ")+".";
 const before=trace.baseline_eligible.map(i=>saved.residual.reason_codes[i]);
 const after=trace.challenger_eligible.map(i=>saved.residual.reason_codes[i]);
 const removed=before.slice(0,3).filter(c=>!after.includes(c));
 const added=after.slice(0,3).filter(c=>!before.includes(c));
 const displaced=before.slice(0,3).filter(c=>after.indexOf(c)>=3);
 const promoted=after.slice(0,3).filter(c=>before.indexOf(c)>=3);
 const labels=codes=>codes.map(shortReason).join(", ");
 const result=[];
 if(added.length)result.push("The challenger newly qualified these reasons — "+labels(added)+".");
 if(removed.length)result.push("These reasons no longer qualified under the challenger — "+labels(removed)+".");
 if(displaced.length)result.push(labels(displaced)+" still qualified, but higher-priority reasons filled the three available slots.");
 if(promoted.length)result.push(labels(promoted)+" already qualified and moved into the first three slots.");
 if(!result.length)result.push("The eligible reasons can be read in priority order under each policy.");
 $("ranking-change").textContent=result.join(" ");
 const elevated="COUNTEROFFER_ELEVATED_SYNTHETIC_RISK";
 const risk=$("ranking-input");
 risk.hidden=!(r.baseline.outcome==="COUNTEROFFER"&&r.challenger.outcome==="COUNTEROFFER"&&(added.includes(elevated)||removed.includes(elevated)));
 if(!risk.hidden){
  const param=saved.mechanisms.groups[current].parameters;
  const band=side=>"above "+rate(side.global.approve_max_estimated_pd_proxy)+" through "+rate(side.global.counteroffer_max_estimated_pd_proxy);
  risk.textContent="This applicant’s estimated default risk was "+rate(r.source.pd)+". The elevated-risk counteroffer band was "+band(param.baseline)+" under the baseline and "+band(param.challenger)+" under the challenger.";
 }
 for(const [id,reasons] of [["ranking-baseline",before],["ranking-challenger",after]]){
  $(id).replaceChildren(...reasons.map(reason=>el("li",shortReason(reason))));
 }
}
function offerEconomics(label,output,source){
 if(output.outcome==="MANUAL_REVIEW")return label+" sent the application to review. Payment, payment as a share of income, and estimated loss on an offer are blank.";
 if(output.outcome==="DECLINE")return label+" declined the application and recorded zero for payment, payment as a share of income, and modeled loss on an offer.";
 if(output.outcome==="APPROVE")return label+" approved the full "+usd(source.request)+" request. The offer carries forward the requested monthly payment ("+usd(output.payment)+"), its share of income ("+rate(output.pti)+"), and the estimated loss ("+usd(output.approvedEL)+").";
 return label+" offered "+usd(output.approved)+", or "+rate(output.approved/source.request)+" of the request. Scaling the requested payment by that share gives "+usd(output.payment)+" a month, or "+rate(output.pti)+" of income. The offered amount times the "+rate(source.pd)+" estimated default risk and "+rate(source.lgd)+" loss share gives "+usd(output.approvedEL)+" in modeled loss.";
}
function recordEconomics(r){
 const panel=$("app-economics");
 panel.open=false;panel.hidden=!["approvedEL","payment","pti"].some(key=>r.changedFields.includes(key));
 if(!panel.hidden){
  $("base-economics").textContent=offerEconomics("The baseline",r.baseline,r.source);
  $("challenger-economics").textContent=offerEconomics("The challenger",r.challenger,r.source);
 }
 const trace=$("rec-other-fields");
 trace.hidden=!(r.changedFields.length&&r.baseline.outcome===r.challenger.outcome&&r.baseline.approved===r.challenger.approved);
 if(!trace.hidden){
  const fields=r.changedFields.map(key=>FIELDS[key].toLowerCase()).join(", ");
  const amount=r.baseline.approved==null?"Neither record includes an offered amount.":"Both recorded "+usd(r.baseline.approved)+" as the offered amount.";
  trace.textContent="The decision stayed the same. "+amount+" The recorded differences were "+fields+".";
 }
}
function drawRecord(){if(!record)return;const r=record;const n=story();$("record").hidden=false;
 $("border-record").hidden=!full||$("filter").value!=="borderline";
 if(!$("border-record").hidden)CampaignBorderline.renderRecord(current,r);
 $("border-ordinary").hidden=!full||$("filter").value==="borderline";
 if(!$("border-ordinary").hidden)CampaignBorderline.renderBrief(current,r,$("border-ordinary"));$("rec-id").textContent=r.applicationId;$("rec-lead").textContent="Baseline: "+category[r.baseline.outcome]+"   ·   Challenger: "+category[r.challenger.outcome];
 const product=human(r.source.product).toLowerCase(),requested=val("request",r.source.request);
 $("rec-context").textContent="Requested "+requested+" · "+product+" · "+r.changedFields.length+" of ten recorded outputs changed.";
 recordEconomics(r);rankEvidence(r);
 const driver=applicationDriver(current,r.applicationId);
 showRuleParameters(r,driver);
 $("app-driver-head").textContent=driver.label;
 $("app-driver-detail").textContent=driver.detail;
 $("app-driver-scope").textContent=driver.scope;
 const replay=current==="CG02"?growthApplication(r):null;
 showPolicyEvidence("app",replay||PolicyMechanisms.explain(saved.mechanisms.groups[current],r));
 const b=r.baseline,c=r.challenger;
 $("record-group").href="#"+new URLSearchParams({group:current,app:r.applicationId,filter:"transition",from:b.outcome,to:c.outcome,view:"group"});
 const offer=v=>v.outcome==="APPROVE"||v.outcome==="COUNTEROFFER";
 const before=labelReason(b.primary),after=labelReason(c.primary);
 let reason;
 if(!saved.phrases[b.primary]||!saved.phrases[c.primary])reason="The recorded primary reasons are "+before+" (baseline) and "+after+" (challenger).";
 else reason=b.primary===c.primary?"Both policies "+before+".":"The baseline "+before+". The challenger "+after+".";
 if(offer(b)!==offer(c)) reason+=offer(c)?" The challenger offered "+usd(c.approved)+". The baseline made no offer.":" The challenger made no offer. The baseline had offered "+usd(b.approved)+".";
 else if(offer(b)&&offer(c)&&b.approved!==c.approved)reason+=" The offered amount moved from "+usd(b.approved)+" to "+usd(c.approved)+".";
 $("rec-reasons").textContent=reason;
 $("rec-assurance").textContent=r.changedFields.length===0?"All ten measured outputs agree for this application.":"";
 if(current==="CG06"){
  const expected=expectedCG06(r.applicationId),didMove=b.outcome!==c.outcome;
  let assessment=expected?(b.outcome==="MANUAL_REVIEW"&&c.outcome==="DECLINE"?"A review-to-decline move was expected and observed.":"The archived decisions differ from the expected review-to-decline move."):(didMove?"The decision changed outside the expected group.":"The failed-counteroffer rule predicted no move. The decision category stayed the same.");
  const ex=saved.rule.examples;
  const x=saved.traces[r.applicationId];
  if(x){
   const label={"expected loss cap":"modeled-loss limit","payment target":"payment limit","request or product cap":"request or product limit"}[x[3]]||x[3];
   assessment+=x[4]==="below requested amount"?" The "+label+" left a proposed "+usd(x[1])+" on a "+usd(x[0])+" request. The rule required a smaller amount for a counteroffer.":" The "+label+" left a rounded candidate of "+usd(x[1])+", below the required "+usd(x[2])+".";
  }
  if(ex.unchanged_review&&r.applicationId===ex.unchanged_review.application_id)assessment+=" The debt-to-income review route took effect before any counteroffer was considered.";
  if(r.applicationId===ex.expected_no_change.application_id){const x=ex.expected_no_change.test;assessment+=" Both policies could offer "+usd(x.rounded_ceiling)+" on the requested "+usd(x.request)+".";}
  $("rec-assurance").textContent="Independent routing check. "+assessment;
 }
 if(current==="CG18"&&r.applicationId===saved.sizing.CG18.featured.application)$("rec-assurance").textContent="An independent sizing check found the modeled-loss cap limited this offer. The challenger’s rounded amount cleared its minimum by "+usd(saved.sizing.CG18.featured.challenger.margin)+".";
 $("public-case").href="https://andrew-goad.github.io/credit_decisioning_strategy/?comparison="+encodeURIComponent(current)+"&app="+encodeURIComponent(r.applicationId)+"#paired-case";
 const fields=Object.keys(FIELDS).filter(k=>!$("changed-only").checked||r.changedFields.includes(k));$("details").replaceChildren(...fields.map(k=>{const tr=el("tr");tr.classList.toggle("changed",r.changedFields.includes(k));const key=el("td",FIELDS[k]);tr.append(key,el("td",val(k,r.baseline[k])),el("td",val(k,r.challenger[k])));return tr}));
 if(!fields.length){const tr=el("tr"),td=el("td","All ten recorded values stayed the same.");td.colSpan=3;tr.append(td);$("details").append(tr)}
 $("profile").replaceChildren(...Object.entries(PROFILES).map(([k,label])=>{const item=el("div");item.append(el("dt",label),el("dd",val(k,r.source[k],true)));return item}));
 const entries=[["Source",r.sourceRun+" · "+group().population_id],["Baseline",execution(r.baseRun,r.baselineProvenance)],["Challenger",execution(r.challengerRun,r.challengerProvenance)]];
 $("provenance").replaceChildren(...entries.map(([title,text])=>{const p=el("p");p.append(el("strong",title+". "),document.createTextNode(text));return p}));
 $("list").querySelectorAll("tr").forEach(tr=>tr.classList.toggle("picked",tr.dataset.id===r.applicationId))}
function execution(run,meta){return run+" · Observed "+(meta?.observedUTC||"time unavailable")+(meta?.basis?" · "+meta.basis.replaceAll("-"," "):"")}
async function showRecord(input,focus=false,updateURL=false,alignCell=false){const raw=String(input||"").trim().toUpperCase().replace(/^APP-/,"");
 if(!/^\d{1,8}$/.test(raw)||Number(raw)<1||Number(raw)>50000){$("search-message").textContent="Enter an application ID from APP-00000001 to APP-00050000.";return}
 const app="APP-"+String(Number(raw)).padStart(8,"0"), stored=saved.cases[current][app], token=++recordToken;
 try{const r=stored||(full?await CampaignDrill.get(current,app):null);if(token!==recordToken)return;
 if(!r){$("search-message").textContent="This preview includes worked examples for this pair. Open the extracted campaign kit to look up every ID.";return}
 if(alignCell){selectedCell=[r.baseline.outcome,r.challenger.outcome];renderCell()}
 record=r;$("search-message").textContent="";$("app-id").value=r.applicationId;drawRecord();if(updateURL)address(r.applicationId);if(focus)jump("record")}
 catch(err){if(token!==recordToken)return;clearRecord();$("search-message").textContent=err.message}}
async function loadList(autoPick,selectId=null){if(!full)return;const token=++listToken, g=current;$("list-summary").textContent="Reading matched applications…";$("prev").disabled=$("next").disabled=true;$("list").replaceChildren();
 try{const r=await CampaignDrill.list(g,{filter:$("filter").value,field:$("field").value,from:$("from").value,to:$("to").value,border:$("filter").value==="borderline"?CampaignBorderline.options():null,page,pageSize:8});if(token!==listToken)return;lastResult=r;page=r.page;pages=r.pages;$("prev").disabled=page<=1;$("next").disabled=page>=pages;
 const start=(page-1)*r.pageSize+1,end=Math.min(page*r.pageSize,r.total);$("list-summary").textContent=r.total?num(start)+"–"+num(end)+" of "+num(r.total)+" matching applications":"No applications match this selection.";
 $("list").replaceChildren(...r.rows.map(row=>{const tr=el("tr"),td=el("td");tr.dataset.id=row.applicationId;tr.classList.toggle("picked",row.applicationId===record?.applicationId);td.append(btn(row.applicationId,()=>showRecord(row.applicationId,true,true)));tr.append(td,el("td",category[row.before]),el("td",category[row.after]),el("td",String(row.changedFields.length),"num"));return tr}));
 if(autoPick&&r.rows.length){await showRecord(r.rows[0].applicationId,false,false);if(token===listToken&&record)address(record.applicationId,true)}
 if(!r.total&&autoPick)clearRecord();}
 catch(err){if(token!==listToken)return;$("list-summary").textContent=err.message;lastResult=null}}
function chooseGroup(id,state=null,focusOnArrival=false){
 if(!byId.has(id))id="CG02";
 current=id;page=Math.min(6250,Math.max(1,parseInt(state?.get("page")||1,10)||1));
 clearRecord();$("group").value=id;$("changed-only").checked=false;
 const transition=state?.get("filter")==="transition"?[state.get("from"),state.get("to")]:null;
 const linkedCell=state?.get("cell")?.split("/");
 selectedCell=validPair(transition)?transition:validPair(linkedCell)?linkedCell:defaultCell(story());
 if(full)CampaignBorderline.restore(state);
 setOptions(state?.get("filter")||"decision",state?.get("field"),state?.get("from"),state?.get("to"));
 showPortfolio();$("app-id").value="";$("browse").hidden=!full;
 $("mode-note").hidden=full;$("release-link").hidden=!full;
 const borderActive=full&&$("filter").value==="borderline";
 const app=state?.get("app")||(borderActive?null:(validPair(transition)||(!full&&validPair(linkedCell))?saved.decisionGroups[id][selectedCell[0]][selectedCell[1]].example_id:story().example.id));
 if(!state)address(app);
 const showGroup=state?.get("view")==="group"&&validPair(transition);
 // If the link specifies no matrix selection, highlight the borrower’s recorded decisions.
 // The independent list filter stays in place, as does any explicitly selected matrix cell.
 const alignCell=Boolean(state?.get("app"))&&!validPair(transition)&&!validPair(linkedCell);
 if(app)showRecord(app,focusOnArrival&&Boolean(state?.get("app"))&&!showGroup,false,alignCell);
 if(focusOnArrival&&(showGroup||(!state?.get("app")&&(validPair(transition)||validPair(linkedCell)))))jump("cell-story");
 if(focusOnArrival&&borderActive&&!state?.get("app"))jump("applications");
 loadList(borderActive&&!app)
}
$("back-matrix").onclick=()=>{$("matrix").querySelector('button[aria-pressed="true"]').focus()};
if(!full){
 for(const a of document.querySelectorAll(".run-guide"))a.href="https://andrew-goad.github.io/enterprise-reconciliation-reporting/run-your-own.html";
 for(const link of document.querySelectorAll(".campaign-insights,.engine-quality-link"))link.href="https://andrew-goad.github.io/enterprise-reconciliation-reporting/campaign-insights.html"+link.hash;
 document.querySelector(".project-docs").href="https://andrew-goad.github.io/enterprise-reconciliation-reporting/documentation.html";
 $("group-csv").href="https://andrew-goad.github.io/enterprise-reconciliation-reporting/Decision_Group_Scorecard.csv";
 $("mode-note").append(document.createTextNode(" The extracted kit also includes the run guide for offline use."));
}
$("policy-settings-link").href=saved.rule.sources.parameter_cards;
$("decision-rule-link").href=saved.rule.sources.written_rule.split("#")[0];
groups.forEach(g=>addOption($("group"),g.id,g.id+" · "+g.name));Object.entries(FIELDS).forEach(([k,v])=>addOption($("field"),k,v));
for(const x of CATS){addOption($("from"),x,category[x]);addOption($("to"),x,category[x])}
$("reset").onclick=()=>{chooseGroup("CG02");$("group").focus()};
$("group").onchange=()=>{
  if(full&&$("filter").value==="borderline"){
   const state=new URLSearchParams({group:$("group").value,filter:"borderline",...CampaignBorderline.options()});
   chooseGroup($("group").value,state,false);address(null);
  }else chooseGroup($("group").value);
 };$("look-all").onclick=()=>{$("browse-all").open=true;$("browse-all").scrollIntoView({block:"start"});$("browse-all").querySelector("summary").focus({preventScroll:true})};
for(const id of ["filter","field","from","to","border-scope-choice","border-side","border-rule","border-outcome"]){$(id).onchange=()=>{page=1;showFilterControls();if($("filter").value==="transition"){selectedCell=[$("from").value,$("to").value];renderCell()}clearRecord();address(null);loadList(true)}}
for(const link of document.querySelectorAll(".border-open"))link.addEventListener("click",e=>{
 if(!full)return;
 e.preventDefault();const q=new URLSearchParams({group:current,filter:"borderline"});chooseGroup(current,q,true);address(null);
});
function shift(n){if(!full||page+n<1||page+n>pages)return;page+=n;clearRecord();address(null);loadList(true)}
$("prev").onclick=()=>shift(-1);$("next").onclick=()=>shift(1);$("changed-only").onchange=drawRecord;
$("search").onsubmit=e=>{e.preventDefault();showRecord($("app-id").value,true,true)};
document.querySelectorAll("[data-jump]").forEach(a=>a.addEventListener("click",e=>{e.preventDefault();jump(a.dataset.jump)}));
document.addEventListener("keydown",e=>{if(e.key==="Escape"&&$("menu").open){$("menu").open=false;$("menu").querySelector("summary").focus()}});
window.addEventListener("hashchange",()=>{const q=query();chooseGroup(q.get("group"),q,true)});
const initial=query();chooseGroup(initial.get("group"),initial,true);

document.getElementById("campaign-load-status").hidden = true;
}
