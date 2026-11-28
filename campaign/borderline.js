/* Display the archived application, policy cutoffs and controlled policy probes together.
   Membership is evaluated from per-run bitmaps; it is independent of the worked examples. */
(() => {
  "use strict";
  const $ = id => document.getElementById(id);
  const data = window.CDSBorderlineData;
  if (!data) return;
  const pairs = new Map(data.study.comparisons.map(pair => [pair.id, pair]));
  const labels = {APPROVE:"Approve", COUNTEROFFER:"Counteroffer", MANUAL_REVIEW:"Manual review", DECLINE:"Decline"};
  const names = {approve_max_estimated_pd_proxy:"Approval · default risk",approve_max_dti:"Approval · debt-to-income",decline_min_dti:"Decline · debt-to-income"};
  const sides = {baseline:"Baseline",challenger:"Challenger"};
  const controls = {scope:"border-scope-choice",side:"border-side",rule:"border-rule",outcome:"border-outcome"};
  const defaults = {scope:"inside",side:"either",rule:"all",outcome:"all"};
  const bytes = new WeakMap();
  function options(){return Object.fromEntries(Object.entries(controls).map(([key,id])=>[key,$(id).value]));}
  function restore(state){
    for(const [key,id] of Object.entries(controls)){
      const value=state?.get(key);
      $(id).value=Array.from($(id).options).some(option=>option.value===value)?value:defaults[key];
    }
  }
  function text(tag,content,cls){
    const node=document.createElement(tag); if(content!=null)node.textContent=content;if(cls)node.className=cls;return node;
  }
  const integer = x => Number(x).toLocaleString('en-US');
  // Original/probe values have at most eight decimal ratio places, including buffer-edge products.
  const pct = x => (Math.round(Number(x)*1e8)/1e6).toLocaleString('en-US',{useGrouping:false,maximumFractionDigits:6});
  function bit(gate,seq){
    if(!Number.isInteger(seq)||seq<1||seq>data.membership.application_count)return false;
    if(!bytes.has(gate))bytes.set(gate,Uint8Array.from(atob(gate.bits),c=>c.charCodeAt(0)));
    return Boolean(bytes.get(gate)[(seq-1)>>3] & (1<<((seq-1)&7)));
  }
  function cohort(opts){return opts.scope==="cleared"?data.membership.cleared_approval:data.membership;}
  function entries(group,opts){
    const dataset=cohort(opts),pair=pairs.get(group);
    if(!dataset||!pair)return [];
    return Object.keys(sides).filter(s=>opts.side==="either"||!opts.side||opts.side===s).flatMap(side=>{
      const run=pair[side+"_run"];
      return dataset.runs[run].gates.filter(g=>!opts.rule||opts.rule==="all"||g.parameter===opts.rule)
        .map(g=>({side,run,gate:g,measure:pair.gates.find(x=>x.side===side&&x.parameter===g.parameter)}));
    });
  }
  function qualifies(gate,seq,outcome,selected){
    return (selected==="all"||outcome===selected)&&bit(gate,seq);
  }
  function matcher(group,options){
    const opts={...defaults,...options};const gates=entries(group,opts);
    return (_mask,before,after,seq)=>gates.some(({side,gate})=>
      qualifies(gate,seq,side==="baseline"?before:after,opts.outcome));
  }
  const metricCases=g=>[...Object.values(g.neighbors),...g.demonstrations].filter(Boolean);
  function navButton(label,handler){
    const button=text("button",label);button.type="button";button.addEventListener("click",handler);return button;
  }
  function chosenScope(opts,side,rule,outcome,id){
    const state=new URLSearchParams({group:$("group").value,filter:"borderline",scope:opts.scope,side,rule,outcome,app:id});
    // A normal fragment change preserves the browser's back and forward history.
    if(location.hash.slice(1)===state.toString())$("record").scrollIntoView();else location.hash=state.toString();
  }
  function renderControls(group,onRecord){
    const opts=options(),pair=pairs.get(group),counts=cohort(opts)?.comparisons[group];
    if(!counts)return;
    const cleared=opts.scope==="cleared";
    $("border-intro").textContent=cleared?
      "These applications were approved just outside a policy’s review margin. Their original risk or debt-to-income was less than 0.01 percentage point, or exactly 0.01 point, below its lower edge.":
      "These applications were inside the review margin of an original policy. Select an outcome to see who was close to a cutoff when that policy approved, counteroffered, sent the file to review or declined.";
    $("border-scope").textContent=`Across the full ${group} pair, ${integer(counts.baseline_count)} qualify on the baseline, ${integer(counts.challenger_count)} on the challenger, and ${integer(counts.both_count)} on both. That is ${integer(counts.either_count)} distinct applications in this definition. The list count reflects your selections.`;
    $("border-band").textContent=cleared?
      "Start at the lower edge of the original approval-risk or approval debt-to-income review band. Include actual approvals from 0.01 percentage point below that edge up to, but excluding, the edge itself. This is a study window. A decline, review or counteroffer selection has zero matches.":
      "For each of the three measured rules, use the policy’s own cutoff and configured review buffer. Include both endpoints. The radius is the larger of the cutoff times the buffer ratio or 0.000001 in raw ratio units. A 5% buffer around an 8% risk cutoff, for example, covers 7.6% through 8.4%.";
    const nearest=$("border-neighbor-list");nearest.replaceChildren();
    $("border-nearest").hidden=cleared;
    if(!cleared){
      nearest.append(text("p","For each original policy cutoff, these are the closest observations among all 50,000 applications. A tied value is represented by the lowest application ID. The list below the controls still contains every matching application."));
      for(const {side,measure,gate} of entries(group,opts)){
        const values=Object.entries(measure.neighbors).filter(([,row])=>row&&(opts.outcome==="all"||row[side+"_decision"]===opts.outcome));
        if(!values.length)continue;
        const card=text("div",null,"border-item");card.append(text("strong",sides[side]+" · "+names[measure.parameter]+" · "+pct(measure.cutoff)+"%"));
        for(const [position,row] of values){
          const line=text("p");const observed=pct(row.observed_value)+"%";const gap=pct(Math.abs(Number(row.signed_distance)));
          const note=position==="at"?"exactly at":gap+" percentage points "+position;
          line.append(navButton(row.id,()=>onRecord(row.id)),document.createTextNode(" · "+observed+" ("+note+") · "+labels[row.baseline_decision]+" → "+labels[row.challenger_decision]+". "+integer(row.tied_at_distance)+" at this distance on this side."));
          card.append(line);
        }
        if(!measure.neighbors.at)card.append(text("small","No original application landed exactly at this cutoff."));
        nearest.append(card);
      }
    }
    const box=$("border-examples");box.replaceChildren();
    if(group==="CG02"){
      const lab=text("strong","Test a CG02 decision");const row=text("div",null,"border-examples");
      const demos=[
        ["Approve · just cleared","cleared","approve_max_estimated_pd_proxy","APPROVE","APP-00029058"],
        ["Counteroffer","inside","approve_max_estimated_pd_proxy","COUNTEROFFER","APP-00036598"],
        ["Manual review","inside","approve_max_estimated_pd_proxy","MANUAL_REVIEW","APP-00037795"],
        ["Decline · just over","inside","decline_min_dti","DECLINE","APP-00010877"],
        ["Decline · exact cutoff","inside","decline_min_dti","DECLINE","APP-00010660","challenger"],
        ["Decline · hard stop","inside","decline_min_dti","DECLINE","APP-00007635"]];
      for(const [label,scope,rule,outcome,id,side="baseline"] of demos)row.append(navButton(label,()=>chosenScope({scope},side,rule,outcome,id)));
      box.append(lab,text("p","Each worked example opens its own policy, cutoff and outcome."),row);
    } else {
      const row=text("div",null,"border-examples");const added=new Set();
      // A case can qualify under both policies. Offer a replay only for the same
      // policy and cutoff that supplied the original outcome and the actual probe.
      for(const {side,gate,measure} of entries(group,opts)){
        for(const item of metricCases(measure)){
          const outcome=item[side+"_decision"],seq=Number(item.id.slice(4));
          if(!added.has(outcome)&&item.decision_changes_across_gate&&qualifies(gate,seq,outcome,opts.outcome)){
            added.add(outcome);
            const button=navButton(labels[outcome]+" · "+item.id,()=>onRecord(item.id));
            button.dataset.side=side;button.dataset.rule=gate.parameter;
            button.title=sides[side]+" · "+names[gate.parameter];
            row.append(button);
          }
        }
      }
      if(row.childElementCount)box.append(text("strong","Test an application from this selection"),row);
    }
  }
  function renderBrief(group,record,container){
    const seq=Number(record.applicationId.slice(4));
    const candidates=scope=>entries(group,{...defaults,scope}).filter(entry=>bit(entry.gate,seq));
    const inside=candidates("inside"),cleared=candidates("cleared");
    const label=entry=>sides[entry.side].toLowerCase()+" "+names[entry.measure.parameter].replace(" · "," ").toLowerCase();
    const pieces=[];
    if(inside.length)pieces.push("The application fell inside "+inside.map(label).join(", ")+" review "+(inside.length===1?"band.":"bands."));
    else pieces.push("The application fell outside all three measured cutoff bands under both policies.");
    if(cleared.length)pieces.push("It also qualified as a recorded approval just outside the lower review edge for "+cleared.map(label).join(", ")+".");
    const primary=inside.length?inside:cleared;
    if(primary.length){
      const nearest=primary.map(entry=>{
        const input=Number(record.source[entry.measure.input]);
        const threshold=Number(inside.length?entry.measure.cutoff:entry.gate.lower_edge);
        return {entry,input,threshold,gap:Math.round((input-threshold)*1e8)/1e8};
      }).sort((a,b)=>Math.abs(a.gap)-Math.abs(b.gap))[0];
      const metric=nearest.entry.measure.input==="pd"?"modeled risk":"debt-to-income";
      const kind=inside.length?"cutoff":"lower review edge";
      const margin=nearest.gap===0?"exactly at the "+kind:pct(Math.abs(nearest.gap))+" percentage points "+(nearest.gap<0?"below":"above")+" it";
      pieces.push(`The smallest percentage-point gap was for the ${sides[nearest.entry.side].toLowerCase()} ${names[nearest.entry.measure.parameter].toLowerCase()} rule. Recorded ${metric} was ${pct(nearest.input)}% against a ${pct(nearest.threshold)}% ${kind}, ${margin}.`);
    }
    if(inside.length)pieces.push("The final decision also depends on the other policy rules.");
    const p=text("p",pieces.join(" "));
    const hasProof=primary.some(({measure})=>metricCases(measure).some(item=>item.id===record.applicationId)) ||
      (cleared.length&&data.study.approval_edge.comparison===group&&data.study.approval_edge.id===record.applicationId);
    const link=text("a",hasProof?"Inspect the controlled cutoff test":inside.length?"See the original cutoffs and distances":(cleared.length?"See how close the approval was":"Inspect the distances to these cutoffs"));
    const params=new URLSearchParams({group,filter:"borderline",app:record.applicationId});
    if(!inside.length&&cleared.length)params.set("scope","cleared");
    link.href="#"+params;
    container.replaceChildren(text("strong","Distance to the decision rules"),p,link);
  }
  function renderRecord(group,record){
    const opts=options(),pair=pairs.get(group),id=record.applicationId,seq=Number(id.slice(4)),cleared=opts.scope==="cleared";
    const original={baseline:record.baseline.outcome,challenger:record.challenger.outcome};
    const all=entries(group,opts);
    const matches=all.filter(({side,gate})=>qualifies(gate,seq,original[side],opts.outcome));
    const matched=matches.length>0;
    $("border-record-summary").textContent=matched?
      `${id} meets this selection on ${matches.length} policy ${matches.length===1?"cutoff":"cutoffs"}. The recorded decisions were ${labels[original.baseline].toLowerCase()} under baseline and ${labels[original.challenger].toLowerCase()} under challenger.`:
      `${id} falls outside this filter. Baseline recorded ${labels[original.baseline].toLowerCase()} and challenger recorded ${labels[original.challenger].toLowerCase()}. This record is excluded from the matching count.`;
    const distances=$("border-distances");distances.replaceChildren();
    const use=matched?matches:all;
    for(const {side,run,gate,measure} of use){
      const source=Number(record.source[measure.input]);
      const boundary=Number(cleared?gate.lower_edge:measure.cutoff), delta=Math.round((source-boundary)*1e8)/1e8;
      const item=text("div",null,"border-item");
      item.append(text("strong",sides[side]+" · "+names[gate.parameter]));
      item.append(text("span",`${pct(source)}% recorded · ${pct(boundary)}% ${cleared?"lower review edge":"cutoff"}`));
      item.append(text("small",delta===0?"Exactly at the "+(cleared?"lower edge.":"cutoff."):`${pct(Math.abs(delta))} percentage points ${delta<0?"below":"above"} the ${cleared?"lower review edge":"cutoff"}.`));
      const nominal=Number(measure.cutoff);
      const qualifies=bit(gate,seq);
      if(cleared){
        const recorded=labels[original[side]].toLowerCase();
        const position=qualifies?"This recorded approval just cleared the review band.":"This record does not qualify as an approval just below this band.";
        item.append(text("small",`The ${pct(nominal)}% approval ceiling produced a ${pct(boundary)}% lower review edge. This policy recorded ${recorded}. ${position}`));
      }else{
        const membership=qualifies?"inside":"outside";
        const relation=measure.parameter==="decline_min_dti"?(source>=nominal?"met or exceeded the severe-decline floor":"remained below the severe-decline floor"):(source<=nominal?"satisfied this approval ceiling":"exceeded this approval ceiling");
        item.append(text("small",`The input ${relation} and sat ${membership} this rule’s review band. Other rules also apply.`));
      }
      distances.append(item);
    }
    const proof=$("border-test");proof.replaceChildren();
    const edge=data.study.approval_edge;
    if(cleared&&matched&&id===edge.id&&group===edge.comparison&&opts.side!=="challenger"&&(opts.rule==="all"||opts.rule===edge.parameter)){
      proof.append(text("h5","The approval just outside manual review"));
      proof.append(text("p",`This application’s risk was ${pct(edge.observed_value)}%, only ${pct(edge.distance_below_edge)} percentage points below the original ${pct(edge.original_lower_edge)}% review edge. The baseline approved the full ${(edge.original.offer_cents/100).toLocaleString("en-US",{style:"currency",currency:"USD"})} request.`));
      proof.append(text("p",`Changing only the baseline approval-risk ceiling from ${pct(edge.configured_cutoff)}% to ${pct(edge.last_unchanged.nominal_cutoff)}% kept the approval. At ${pct(edge.first_change.nominal_cutoff)}%, the review edge became ${pct(edge.first_change.effective_lower_edge)}%, and the same application went to manual review. This took ${edge.nominal_steps_to_change} policy increments from the original ceiling.`));return;
    }
    if(!matched)return;
    const seen=new Set();
    for(const {measure,side} of matches){
      const example=metricCases(measure).find(e=>e.id===id);
      if(!example||seen.has(side+measure.parameter))continue;
      seen.add(side+measure.parameter);
      const value=Number(example.observed_value),step=Number(measure.step);
      const verdict=answer=>answer?labels[answer]:"Invalid policy setting";
      const changed=Boolean(example.decision_changes_across_gate);
      const block=text("div",null,"border-probe");block.append(text("h5",sides[side]+" one-rule test · "+names[measure.parameter]));
      block.append(text("p",`Keep the full application and every other setting fixed. Replace only the policy cutoff, moving it around this application’s ${pct(value)}% input. Its original policy cutoff was ${pct(measure.cutoff)}%.`));
      const grid=text("div",null,"border-grid");
      for(const [title,x,answer] of [["Below",value-step,example.replay_below],["At equality",value,example.replay_at],["Above",value+step,example.replay_above]]){
        const cell=text("div",null,"border-item");cell.append(text("small",title+" · cutoff "+pct(x)+"%"),text("strong",verdict(answer)));grid.append(cell);
      }
      block.append(grid);
      let unchanged="The final decision stayed the same at all three settings.";
      if(example.valid_probes===2)unchanged="Both legal settings produced the same final decision.";
      if(example.valid_probes<2)unchanged="Fewer than two tested settings were legal. These probes cannot establish whether the decision would change.";
      block.append(text("p",changed?"Changing this cutoff alone changed the final decision between the tested settings.":unchanged));
      if(example.valid_probes<3)block.append(text("p","An invalid setting would violate the policy’s configured bounds or ordering. The engine makes no decision at that setting.","small"));
      if(group==="CG02"&&id==="APP-00010660"&&side==="challenger"&&measure.parameter==="decline_min_dti")block.append(text("p","This application was exactly at growth’s original 63.00% decline floor. Keeping every other growth setting fixed and moving only the floor to 63.01% produced a $13,500 counteroffer. A lower floor would violate the policy’s ordering rules."));
      if(group==="CG02"&&id==="APP-00007635"&&side==="baseline"&&measure.parameter==="decline_min_dti")block.append(text("p","This applicant hit an independent hard-stop decline. Another applicant, APP-00010877, had the same 60.01% debt-to-income ratio and went to manual review when only the decline floor moved to 60.02%."));
      if(group==="CG02"&&id==="APP-00010877"&&side==="baseline"&&measure.parameter==="decline_min_dti")block.append(text("p","Equality triggers the severe debt-to-income decline. At the next higher floor the applicant goes to review. The hard-stop example above has the same 60.01% ratio and stays declined."));
      if(group==="CG02"&&id==="APP-00036598"&&side==="baseline"&&measure.parameter==="approve_max_estimated_pd_proxy")block.append(text("p","The recorded growth policy approved the full request. In a separate, larger test, replacing only the baseline’s 8% risk ceiling with growth’s 10% ceiling changed the $18,500 counteroffer to a $18,509.50 approval. Putting the 8% ceiling back into growth restored the $18,500 counteroffer. The equality test above still sends the application to review."));
      proof.append(block);
    }
    if(!seen.size)proof.append(text("p","The archived inputs establish the measured distance and both actual decisions. A one-rule replay is available for selected worked examples.","small"));
  }
  window.CampaignBorderline=Object.freeze({matcher,options,restore,renderControls,renderRecord,renderBrief});
})();
