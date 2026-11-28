"""Count a matched record once within each stratification of output type and policy support."""
import argparse
import base64
import collections
import json
import struct
from pathlib import Path

def classification(sets):
    if len(sets)==1:
        return ('one_sufficient_family' if len(sets[0])==1 else 'one_required_combination')
    return 'multiple_sufficient_combinations'

def go(source):
    groups=json.loads(source.read_text())['groups']
    by_output=collections.defaultdict(collections.Counter)
    exact_family=collections.defaultdict(collections.Counter)
    label_family=collections.Counter()
    label_shape=collections.Counter()
    label_to_exact=collections.Counter()
    exact_sample=collections.defaultdict(list)
    per_group={}
    sample_under_two={}
    strict_differences=0
    retained_terms=collections.Counter()
    for gid,g in groups.items():
        rule={r['label']:r for r in g['rules']}
        codes=struct.unpack('<50000H',base64.b64decode(g['app_codes']))
        total_codes=collections.Counter(codes)
        group=collections.defaultdict(collections.Counter)
        # Cross-check patterns based on actual compact per-application codes.
        for p in g['portfolio']['patterns']:
            r=rule[p['label']]
            n=p['count']
            assert n==total_codes[g['rules'].index(r)]
            k=r['result']
            if k not in ('decision','path','amount'):
                by_output[k]['observed_fields']+=n
                group[k]['observed_fields']+=n
                continue
            sets=r['minimal_setting_sets']; labelsets=r['decision_only_minimal_setting_sets']
            shape=classification(sets); by_output[k][shape]+=n;group[k][shape]+=n
            chosen=' OR '.join(' + '.join(s) for s in sets)
            exact_family[k][chosen]+=n
            if len(exact_sample[(k,chosen)])<3:
                exact_sample[(k,chosen)].append((gid,p['example'],n))
            if k=='decision':
                shape2=classification(labelsets)
                label_shape[shape2]+=n;label_to_exact[shape2+' -> '+shape]+=n
                label_family[' OR '.join(' + '.join(s) for s in labelsets)]+=n
                if labelsets!=sets:strict_differences+=n
                if labelsets!=sets and (gid,shape) not in sample_under_two:
                    sample_under_two[(gid,shape)]=(p['example'],n,labelsets,sets)
        per_group[gid]=group
    return {'by_mutually_exclusive_output':by_output,'decision_label_only_shape':label_shape,
            'decision_label_to_exact_shape':label_to_exact,'decision_label_only_family':label_family,
            'exact_decision_route_and_amount_by_family':exact_family,'scope_depends_on_target':strict_differences,
            'per_group':per_group,'selected_examples':[{ 'group':pair[0],'shape':pair[1],'id':v[0],'count':v[1],
            'label_only':v[2],'exact':v[3]} for pair,v in sample_under_two.items()]}
if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('source',type=Path);parser.add_argument('output',type=Path)
    opts=parser.parse_args()
    opts.output.write_text(json.dumps(go(opts.source),indent=2)+'\n')
