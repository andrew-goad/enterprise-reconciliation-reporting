/* Counts refer to the complete registered pair or decision cell, regardless of list filters. */
(function (root) {
  'use strict';
  const number = value => value.toLocaleString('en-US');
  const rate = (value, total) => (100 * value / total).toFixed(1) + '%';
  const decision = {APPROVE:'approval', COUNTEROFFER:'counteroffer', MANUAL_REVIEW:'manual review', DECLINE:'decline'};

  function borderLabel(group, side, field) {
    const parameters = {
      'modeled-risk approval limit':'approve_max_estimated_pd_proxy',
      'debt-to-income approval limit':'approve_max_dti',
      'severe debt-to-income decline floor':'decline_min_dti'
    };
    const study = root.CDSBorderlineData?.study?.comparisons.find(pair => pair.id === group);
    const gate = study?.gates.find(g => g.side === side && g.parameter === parameters[field]);
    return side + ' ' + field + (gate ? ' of ' + Number((100 * Number(gate.cutoff)).toFixed(6)) + '%' : '');
  }
  function headed(element, lines) {
    if (!element) return;
    element.replaceChildren();
    for (const text of lines) {
      const p = element.ownerDocument.createElement('p');
      p.textContent = text;
      element.appendChild(p);
    }
  }
  function leadGate(group, v) {
    if (!v.top_count) return '';
    if (v.top.length === 1) {
      return 'The ' + borderLabel(group, ...v.top[0]) + ' had the largest nearby group (' + number(v.top_count) + ').';
    }
    // The same configured threshold often reappears on both sides.
    const names = v.top.map(([side, field]) => borderLabel(group, side, field));
    return 'The largest band count was ' + number(v.top_count) + ', shared by ' + names.join(' and ') + '.';
  }
  function edgeText(v) {
    if (!v.just_cleared) return '';
    const noun = v.just_cleared === 1 ? 'application was' : 'applications were';
    return 'Separately, ' + number(v.just_cleared) + ' ' + noun + ' approved just outside a review band on at least one side, within 0.01 percentage point below its lower edge.' +
      (v.cleared_overlap ? ' Of these, ' + number(v.cleared_overlap) + ' also met a tracked band on either side.' : '');
  }
  function portfolioText(group) {
    const v = root.CDSBorderlineNarrativeCounts?.pairs[group]?.portfolio;
    if (!v) return [];
    return ['Under the baseline or challenger, ' + number(v.affected) + ' of ' + number(v.population) +
      ' applications were inside a review band around a tracked risk or debt-to-income cutoff. Each application counts once. ' +
      'Of those, ' + number(v.affected_moved) + ' (' + rate(v.affected_moved,v.affected) + ') changed final decision and ' + number(v.affected_same) + ' kept it.',
      leadGate(group,v) + ' A nearby value identifies applications to inspect. The policy replay below tests which changes reproduce the result. ' +
      edgeText(v)].filter(Boolean);
  }
  function cellText(group, from, to) {
    const v = root.CDSBorderlineNarrativeCounts?.pairs[group]?.cells[from+'|'+to];
    if (!v) return [];
    if (!v.population) return ['No archived application took this path. There is no cutoff example for this decision pair.'];
    const label = from === to ? 'applications keeping ' + decision[from] : 'applications moving from ' + decision[from] + ' to ' + decision[to];
    const lines = [number(v.affected) + ' of ' + number(v.population) + ' ' + label +
      ' fell in at least one of the three tracked review bands on either policy (' + rate(v.affected,v.population) + ').'];
    if (v.affected) {
      lines.push('The baseline alone flagged ' + number(v.only_baseline) + ' for proximity, the challenger alone flagged ' + number(v.only_challenger) +
        ', and both policies flagged ' + number(v.both) + '. ' + leadGate(group,v));
      if (from === to) lines.push(number(v.outputs_within) + ' of those ' + number(v.affected) + ' kept the decision but changed another tracked output, such as a reason, route or offer term.');
    } else lines.push('This group has no application inside the tracked bands. Other policy dimensions are covered by the recorded paths and comparisons.');
    const edge=edgeText(v); if (edge) lines.push(edge);
    return lines;
  }
  root.BorderlineNarratives = {
    portfolio: (group,el) => headed(el,portfolioText(group)),
    cell: (group,from,to,el) => headed(el,cellText(group,from,to)),
    portfolioText, cellText
  };
})(typeof window === 'undefined' ? globalThis : window);
