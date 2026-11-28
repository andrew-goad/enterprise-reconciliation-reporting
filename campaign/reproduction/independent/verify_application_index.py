"""Verify every listed application's transition and field-change filter against the source.
python verify_application_index.py CDS_ROOT EXPLORER_FOLDER --output index-checks.json
Python standard library. Validates content of JavaScript asset wrappers without executing them.
"""
import argparse
import base64
from decimal import Decimal
import gzip
import hashlib
import json
from pathlib import Path

CATEGORIES = ['APPROVE','COUNTEROFFER','MANUAL_REVIEW','DECLINE']


def embedded(folder,name):
    contents=(folder/(name+'.js')).read_text(encoding='utf-8').strip()
    start='window.CDSCampaignPayload('
    if not contents.startswith(start) or not contents.endswith(');'):
        raise ValueError('Unknown asset format: '+name)
    returned_name,body=json.loads('['+contents[len(start):-2]+']')
    if returned_name!=name:
        raise ValueError('Registration mismatch: '+name)
    return body


def verify(cds,explorer):
    source=cds/'site/data/full'
    folder=explorer/'drill-data'
    raw_manifest=(source/'manifest.json').read_bytes()
    manifest=json.loads(raw_manifest)
    meta=embedded(folder,'meta')
    if (meta['sourceManifestSha256']!=hashlib.sha256(raw_manifest).hexdigest() or
        meta['groups']!=manifest['groups'] or meta['categories']!=CATEGORIES or
        meta['sourceFields']!=manifest['sourceFields'] or meta['runs']!=manifest['runs'] or
        meta['executionProvenance']!=manifest['executionProvenance']):
        raise ValueError('Packaged catalog does not match source')
    indexes={}
    cases=0
    for group in manifest['groups']:
        blob=base64.b64decode(embedded(folder,'index-'+group),validate=True)
        if hashlib.sha256(blob).hexdigest()!=meta['indexes'][group]['sha256']:
            raise ValueError('Packaged index hash: '+group)
        indexes[group]=gzip.decompress(blob)
        if len(indexes[group])!=3*manifest['applications']:
            raise ValueError('Index count: '+group)
    for original in manifest['shards']:
        lookup=base64.b64decode(embedded(folder,'shard-'+str(original['first'])),validate=True)
        authoritative=(source/original['file']).read_bytes()
        if lookup!=authoritative or hashlib.sha256(lookup).hexdigest()!=original['sha256']:
            raise ValueError('Different source decisions: '+original['file'])
        data=json.loads(gzip.decompress(authoritative),parse_float=Decimal)
        for offset,row in enumerate(data['rows']):
            sequence=offset+data['first']
            pos=(sequence-1)*3
            values,refs=row[2],row[3]
            for group,(left,right) in manifest['groups'].items():
                a,b=values[refs[left]],values[refs[right]]
                bits=tuple(x!=y for x,y in zip(a,b))
                m0,m1,code=indexes[group][pos:pos+3]
                observed=tuple(bool((m0+m1*256)&(1<<i)) for i in range(len(bits)))
                trans=(CATEGORIES[code//4],CATEGORIES[code%4])
                required=(data['words'][a[0]],data['words'][b[0]])
                if observed!=bits or trans!=required:
                    raise ValueError(f'{group} APP-{sequence:08d} is misindexed')
                cases+=1
    return {'result':'pass','shards_byte_identical_to_original':len(manifest['shards']),
            'groups_checked':len(indexes),'application_pair_transition_codes_checked':cases,
            'application_pair_field_indicators_checked':cases*len(manifest['outcomeFields']),
            'source_manifest_sha256':meta['sourceManifestSha256']}


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('cds',type=Path)
    parser.add_argument('explorer',type=Path)
    parser.add_argument('--output',type=Path,required=True)
    args=parser.parse_args()
    receipt=verify(args.cds,args.explorer)
    args.output.write_text(json.dumps(receipt,indent=2)+'\n')
    print(receipt)
