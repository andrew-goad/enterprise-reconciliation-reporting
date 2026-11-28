"""Validate every packaged application drilldown against the campaign summaries and original shards.

Run from the extracted kit: python reproduction/verify_drill.py .
Requires only the Python standard library. No network or browser is required.
"""
import argparse
import base64
from collections import Counter
import gzip
import hashlib
import json
from pathlib import Path

MANIFEST = 'f75d8c848d1a285844d796d293eb7ae3b44bcbd8442d0d3282329332d07dc934'


def read_wrapper(folder, key):
    text = (folder / (key + '.js')).read_text(encoding='utf-8')
    left = 'window.CDSCampaignPayload(' + json.dumps(key) + ','
    if not text.startswith(left) or not text.endswith(');\n'):
        raise ValueError(f'Invalid data wrapper for {key}')
    return json.loads(text[len(left):-3])


def decode(folder, key, info):
    compressed = base64.b64decode(read_wrapper(folder, key), validate=True)
    if hashlib.sha256(compressed).hexdigest() != info['sha256']:
        raise ValueError(f'Checksum differs: {key}')
    data = gzip.decompress(compressed)
    if len(data) != info['uncompressedBytes']:
        raise ValueError(f'Uncompressed length differs: {key}')
    return data


def require(ok, message):
    if not ok:
        raise ValueError(message)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('kit', type=Path)
    args = parser.parse_args()
    data = args.kit / 'drill-data'
    meta = read_wrapper(data, 'meta')
    require(meta['sourceManifestSha256'] == MANIFEST, 'Unexpected authority manifest')
    report = json.loads((args.kit / 'campaign.json').read_text(encoding='utf-8'))
    summaries = {r['id']: r for r in report['groups']}
    require(set(meta['groups']) == set(summaries), 'Group inventory differs')
    bins = {group: decode(data, 'index-'+group, meta['indexes'][group]) for group in summaries}
    counts = {group: Counter() for group in summaries}
    expected_id = 1
    for part in meta['shards']:
        shard = json.loads(decode(data, 'shard-'+str(part['first']), part))
        require(shard['first'] == expected_id and len(shard['rows']) == part['last']-part['first']+1, 'Incomplete range')
        words = shard['words']
        for sources, sr, outcomes, refs in shard['rows']:
            for group, (a, b) in meta['groups'].items():
                sa, sb = (sr[meta['runSource'][n]] for n in (a,b))
                require(meta['runSource'][a] == meta['runSource'][b] and sources[sa] == sources[sb], 'Source mismatch')
                before, after = outcomes[refs[a]], outcomes[refs[b]]
                categories = (words[before[0]], words[after[0]])
                start = 3*(expected_id-1)
                i, j, transition = bins[group][start:start+3]
                mask = i + 256*j
                decoded = tuple(meta['categories'][idx] for idx in divmod(transition, 4))
                require(decoded == categories, f'{group} {expected_id}: incorrect indexed decision')
                require(mask == sum((v != w) << pos for pos, (v,w) in enumerate(zip(before,after))),
                        f'{group} {expected_id}: incorrect indexed changes')
                count = counts[group]
                count[categories] += 1
                count['any'] += bool(mask)
                for k in range(10):
                    if mask & (1 << k):
                        count[k] += 1
            expected_id += 1
    require(expected_id-1 == meta['applications'], 'Incomplete population')
    for group, summary in summaries.items():
        count = counts[group]
        require(len(bins[group]) == 3*meta['applications'], f'{group}: index length')
        require(count['any'] == summary['any_output_changed'], f'{group}: full outcome total')
        for i,f in enumerate(meta['fieldNames']):
            require(count[i] == summary['field_counts'][f], f'{group}: mismatched field total for {f}')
        for a in meta['categories']:
            for b in meta['categories']:
                require(count[(a,b)] == summary['transitions'][a][b], f'{group}: transition {a} to {b}')
    print(f'Passed: {len(summaries)*meta["applications"]:,} account-pairs, {len(summaries)*len(meta["fieldNames"])} field totals, {len(summaries)*len(meta["categories"])**2} transition cells.')


if __name__ == '__main__':
    main()
