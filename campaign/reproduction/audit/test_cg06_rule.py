"""Regression controls for the expected-versus-observed CG06 audit.

A constructed error exchanges the challenger decisions of two real synthetic
applications. All portfolio transition counts survive. The independent rule must
find the one missed action and the one unexpected action using the application ID.
The source files are opened read-only. The altered observations exist only in memory.

python test_cg06_rule.py PATH_TO_CDS --output cg06_controls.json
"""
import argparse
from pathlib import Path
import json
import check_cg06_rule as audit


def run(repo):
    original = list(audit.archived_pairs(repo))
    unmodified = audit.check(repo, observed_reader=lambda _repo: iter(original))
    held = dict((n,c) for n,_,c in original if n in (16,39))
    audit.require(set(held)=={16,39}, 'Fixture records unavailable')

    def swapped(_repo):
        for n,b,c in original:
            yield n,b,held[39 if n==16 else 16] if n in held else c

    altered=audit.check(repo,observed_reader=swapped)
    audit.require(not unmodified['exceptions'], 'Original source has exceptions')
    audit.require(unmodified['observed_decision_transitions']==altered['observed_decision_transitions'],
                  'The test must preserve the portfolio matrix')
    expected_labels={'APP-00000016':'unexpected_change','APP-00000039':'expected_but_missing'}
    audit.require(altered['exceptions']==expected_labels,'Swapped decisions were not identified correctly')
    require_counts={'expected_and_observed':2218, 'wrong_transition':0,
                    'unexpected_change':1, 'expected_but_missing':1, 'unchanged_as_expected':47780}
    audit.require(all(altered['counts'][k]==v for k,v in require_counts.items()),'Incorrect exception counts')

    def wrong_direction(_repo):
        for n,b,c in original:
            yield n,b,dict(c,outcome='APPROVE') if n==39 else c

    wrong=audit.check(repo,observed_reader=wrong_direction)
    audit.require(wrong['exceptions']=={'APP-00000039':'wrong_transition'}, 'Wrong destination missed')
    return {'scope':'Constructed in-memory test fixtures. The actual archived CG06 decisions are unchanged.',
            'untouched_archive':'pass','swap':{'passed':True,'ids':['APP-00000016','APP-00000039'],
            'portfolio_matrix_preserved':True,'portfolio_offer_movement_unchanged':altered['counts']['offer_membership_changed']==0,
            'counts':require_counts,'detected':altered['exceptions']},
            'wrong_destination':{'passed':True,'detected':wrong['exceptions']}}


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('cds',type=Path)
    p.add_argument('--output',type=Path,required=True)
    args=p.parse_args()
    audit.require(not args.output.resolve().is_relative_to(args.cds.resolve()),'Choose an output outside the source checkout')
    result=run(args.cds)
    args.output.write_text(json.dumps(result,indent=2)+'\n')
    print(json.dumps(result))
