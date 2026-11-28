"""Stream the annotated campaign export and compare all original columns with a separate paired ledger.

python reproduction/verify_policy_export.py PATH_TO_CDS ../campaign-results/all-pairs.csv --output ../policy-export-check.json
The check does not write a second million-row file.
"""
import argparse
import base64
from collections import Counter
import csv
import hashlib
import io
import json
from pathlib import Path
import struct
import sys

KIT=Path(__file__).resolve().parent.parent
sys.path.insert(0,str(KIT))
from export_applications import HEADERS, POLICY_COLUMNS, export
from replay_campaign import require

class AuditStream:
    def __init__(self, original, policy, source_names):
        self.original=csv.reader(original)
        self.policy={g:(base64.b64decode(p['app_codes'],validate=True),p['rules']) for g,p in policy.items()}
        self.source_headers=['source_'+s for s in source_names]
        self.counts=Counter()
        self.header=None
        self.hash=hashlib.sha256()
        self.fixture=None
        residual=json.loads((KIT/'reproduction/residual_policy.json').read_text(encoding='utf-8'))
        self.residual_ids={gid:{row[0] for row in part['records']} for gid,part in residual['groups'].items()}
        self.residual_count=0

    def write(self, line):
        self.hash.update(line.encode('utf-8'))
        annotated=next(csv.reader(io.StringIO(line)))
        reference=next(self.original, None)
        require(reference is not None and annotated[:len(HEADERS)]==reference, 'Original ledger disagrees with annotated export')
        if self.header is None:
            require(annotated==HEADERS+self.source_headers+POLICY_COLUMNS,'Annotated column layout differs')
            self.header=annotated
            return
        data=dict(zip(self.header,annotated,strict=True))
        group,ident=data['comparison_group_id'],data['application_id']
        self.counts[group]+=1
        vector,rules=self.policy[group]
        code=struct.unpack_from('<H',vector,2*(int(ident[4:])-1))[0]
        proof=rules[code]
        require(data['policy_rule']==proof['label'] and data['policy_replay_scope']==proof['scope'], 'Policy headline or scope differs')
        if int(ident[4:]) in self.residual_ids[group]:
            self.residual_count+=1
            require(data['policy_explanation'].startswith(proof['detail']) and 'three reason slots:' in data['policy_explanation'], 'Missing ranked-reason attribution')
        else:
            require(data['policy_explanation']==proof['detail'], 'Unexpected policy detail')
        require(all(data[k] for k in self.source_headers),f'{group} {ident} shared input missing')
        if ident=='APP-00000011' and group=='CG02':
            self.fixture=data


def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('cds',type=Path)
    ap.add_argument('original_csv',type=Path)
    ap.add_argument('--output',type=Path,required=True)
    args=ap.parse_args()
    out=args.output.resolve()
    require(out!=args.original_csv.resolve() and not out.is_relative_to(args.cds.resolve()) and out!=Path(__file__).resolve(),
            'Choose a new output outside the source repository')
    policy=json.loads((KIT/'reproduction/all_policy_drivers.json').read_text())['groups']
    manifest=json.loads((args.cds/'site/data/full/manifest.json').read_text())
    with args.original_csv.open(encoding='utf-8-sig',newline='') as stream:
        audit=AuditStream(stream,policy,manifest['sourceFields'])
        scanned,written=export(args.cds,None,None,False,audit,with_policy=True)
        require(next(audit.original,None) is None,'Annotated export stopped early')
    require(scanned==written==1000000 and len(audit.counts)==20 and set(audit.counts.values())=={50000},'Incomplete coverage')
    require(audit.residual_count==50530,'Missing residual cases')
    case=audit.fixture
    require(case and (case['source_product'],case['source_pd'],case['source_request'])==('AUTO_LOAN','0.092388','40245.87'),
            'CG02 exemplar failed source cross-check')
    receipt={'compared_application_pairs':scanned,'reason_or_route_only_traces':audit.residual_count,'unchanged_original_export_columns':len(HEADERS),
             'shared_source_measurements_per_row':len(manifest['sourceFields']),
             'policy_fields_per_row':POLICY_COLUMNS, 'groups':dict(sorted(audit.counts.items())), 'cg02_case_checked':case['application_id'],
             'annotated_export_sha256':audit.hash.hexdigest()}
    out.write_text(json.dumps(receipt,indent=2)+'\n',encoding='utf-8')
    print('Verified all 1,000,000 annotated application pairs.')

if __name__=='__main__':
    main()
