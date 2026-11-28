/* Run the distributed application interpreter on the entire source population.
 * Usage: node reproduction/audit/verify_all_application_mechanisms.cjs PATH_TO_PINNED_CDS [KIT_ROOT]
 */
"use strict";
const fs=require("node:fs"), path=require("node:path"), zlib=require("node:zlib"), crypto=require("node:crypto");
const [cds,kitArg="."]=process.argv.slice(2);
if (!cds) throw Error("Supply the original pinned CDS checkout");
const kit=path.resolve(kitArg), source=path.join(cds,"site","data","full");
const digest=data=>crypto.createHash("sha256").update(data).digest("hex");
const truth=(value,message)=>{if (!value) throw Error(message);};
const parse=file=>JSON.parse(fs.readFileSync(file));
const data=parse(path.join(kit,"policy_mechanisms.json"));
const rawManifest=fs.readFileSync(path.join(source,"manifest.json"));
truth(digest(rawManifest)===data.sources.manifest_sha256,"CDS manifest identity");
const manifest=JSON.parse(rawManifest);
require(path.join(kit,"policy_mechanisms.js"));
const symbols=new Set(manifest.symbolFields);
const groups=Object.entries(manifest.groups).map(([id,pair])=>({id,pair,rule:data.groups[id],source:manifest.runSource[pair[0]],expected:{},actual:{}}));
const tested=new Set(["COUNTEROFFER_FEASIBILITY_PASSED","COUNTEROFFER_FEASIBILITY_FAILED_TO_REVIEW","COUNTEROFFER_FEASIBILITY_FAILED_TO_DECLINE"]);
const canonical=bundles=>bundles.map(b=>b.slice().sort().join("+")).sort().join("|");
const key=(a,b,c)=>[a,b,c].join("\t");
for (const g of groups) {
  for (const [a,cs] of Object.entries(g.rule.cells)) {
    for (const [b,cell] of Object.entries(cs)) {
      for (const r of cell.sizing_attribution.patterns) {
        g.expected[key(a,b,canonical(r.sufficient_bundles))]=r.applications;
      }
    }
  }
}
let explanations=0, conditionalChanges=0, unassigned=0;
for (const spec of manifest.shards) {
  const bytes=fs.readFileSync(path.join(source,spec.file));
  truth(digest(bytes)===spec.sha256,"Source shard checksum "+spec.file);
  const sh=JSON.parse(zlib.gunzipSync(bytes));
  const unpack=(fields,row)=>Object.fromEntries(fields.map((f,i)=>[f,symbols.has(f)&&row[i]!=null?sh.words[row[i]]:row[i]]));
  for (let i=0;i<sh.rows.length;i++) {
    const [profiles,profileKeys,decisions,decisionKeys]=sh.rows[i];
    const sourceRows=profiles.map(r=>unpack(manifest.sourceFields,r));
    const outcomeRows=decisions.map(r=>unpack(manifest.outcomeFields,r));
    for (const g of groups) {
      const baseline=outcomeRows[decisionKeys[g.pair[0]]], challenger=outcomeRows[decisionKeys[g.pair[1]]];
      const record={source:sourceRows[profileKeys[g.source]],baseline,challenger};
      const text=globalThis.PolicyMechanisms.explain(g.rule,record);
      const here=g.id+"/"+(sh.first+i);
      truth(text && text.headline && text.detail && !/(NaN|undefined|\[object)/.test(text.headline+text.detail),here+" display");
      const changed=tested.has(baseline.resolution)&&tested.has(challenger.resolution)&&
        (baseline.outcome!==challenger.outcome||baseline.approved!==challenger.approved);
      if (changed) {
        conditionalChanges++;
        if (!text.sufficientBundles) {
          if (unassigned<3) console.error(here,"missing attribution");
          unassigned++;continue;
        }
        const k=key(baseline.outcome,challenger.outcome,canonical(text.sufficientBundles));
        g.actual[k]=(g.actual[k]||0)+1;
      } else truth(!text.sufficientBundles,here+" unexpected sizing attribution");
      explanations++;
    }
  }
}
truth(!unassigned,"Changed tested source decisions without a JS causal explanation: "+unassigned);
for (const g of groups) {
  const keys=new Set(Object.keys(g.actual).concat(Object.keys(g.expected)));
  for (const k of keys) truth(g.actual[k]===g.expected[k],g.id+"/"+k+" disagrees with Python");
}
const receipt={
  node:process.version,all_registered_pairs:groups.length,application_narratives_exercised:explanations,
  changed_both_tested_attributions:conditionalChanges,unassigned_changed_tested_decisions:unassigned,
  portfolio_decision_cell_pattern_count_disagreements:0,
  tests:"Checked every source hash. Both the browser and Python independently reproduce the conditional rule patterns grouped by portfolio, decision pair and complete set of minimal setting bundles."
};
truth(explanations===data.sources.paired_application_comparisons,"Application denominator");
truth(conditionalChanges===data.sources.size_or_decision_changed_both_tested,"Conditional change denominator");
const out=JSON.stringify(receipt,null,2)+"\n";
fs.writeFileSync(path.join(kit,"reproduction/audit/full_application_policy_validation.json"),out);
process.stdout.write(out);
