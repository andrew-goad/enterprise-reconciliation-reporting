"""Prepare the file-openable CDS account explorer from a pinned public CDS checkout.

Usage: python prepare_drill.py PATH_TO_CDS OUTPUT_FOLDER
Creates OUTPUT_FOLDER/drill-data next to the supplied drill.js and campaign.html.
Existing identical output is reusable; differing files require a new output folder.
Python 3.10+ standard library only.
"""
from __future__ import annotations

import argparse
import base64
import gzip
import hashlib
import json
import shutil
import tempfile
from pathlib import Path

EXPECTED_MANIFEST = 'f75d8c848d1a285844d796d293eb7ae3b44bcbd8442d0d3282329332d07dc934'
CATEGORIES = ('APPROVE', 'COUNTEROFFER', 'MANUAL_REVIEW', 'DECLINE')
FIELDS = ('outcome', 'approved', 'approvedEL', 'payment', 'pti', 'primary',
          'secondary', 'tertiary', 'path', 'resolution')
FIELD_NAMES = ('decision_outcome', 'approved_amount', 'approved_expected_loss_amount',
               'approved_monthly_payment_proxy', 'approved_payment_to_income_ratio',
               'primary_reason_code', 'secondary_reason_code', 'tertiary_reason_code',
               'decision_path', 'decision_resolution_source')


def digest(data):
    return hashlib.sha256(data).hexdigest()


def require(condition, message):
    if not condition:
        raise ValueError(message)


def wrapper(folder, key, value):
    filename = key + '.js'
    content = 'window.CDSCampaignPayload(' + json.dumps(key) + ',' + json.dumps(value, separators=(',', ':')) + ');\n'
    (folder / filename).write_text(content, encoding='utf-8', newline='\n')
    return filename


def build(source, folder):
    manifest_bytes = (source / 'manifest.json').read_bytes()
    require(digest(manifest_bytes) == EXPECTED_MANIFEST, 'Unexpected CDS source manifest')
    m = json.loads(manifest_bytes)
    require(tuple(m['outcomeFields']) == FIELDS, 'Outcome schema differs')
    pairs = {key: tuple(indices) for key, indices in sorted(m['groups'].items())}
    for group, (left, right) in pairs.items():
        require(m['runSource'][left] == m['runSource'][right], f'{group}: source runs differ')
    packed_indices = {key: bytearray() for key in pairs}
    entries = []
    next_id = 1
    for item in m['shards']:
        first, last = item['first'], item['last']
        compressed = (source / item['file']).read_bytes()
        require(first == next_id and len(compressed) == item['bytes'] and digest(compressed) == item['sha256'],
                f'{item["file"]}: bad range or compressed checksum')
        data = gzip.decompress(compressed)
        require(len(data) == item['uncompressedBytes'] and digest(data) == item['uncompressedSha256'],
                f'{item["file"]}: uncompressed checksum differs')
        shard = json.loads(data)
        require(shard['first'] == first and len(shard['rows']) == last-first+1, 'Incorrect shard dimensions')
        words = shard['words']
        for offset, (profiles, profile_refs, outcomes, outcome_refs) in enumerate(shard['rows']):
            number = first + offset
            require(len(outcome_refs) == len(m['runs']) and len(profile_refs) == len(m['sources']),
                    f'Incomplete observations at application {number}')
            # Validate every lookup before indexing. Identical word IDs in a shard
            # refer to the same literal, so the packed values may be compared directly.
            require(len(set(words)) == len(words), 'Repeated dictionary entry')
            require(all(len(row) == len(FIELDS) for row in outcomes), 'Incomplete outcomes')
            require(all(len(row) == len(m['sourceFields']) for row in profiles), 'Incomplete source profiles')
            require(all(isinstance(ref, int) and 0 <= ref < len(outcomes) for ref in outcome_refs), 'Invalid outcome reference')
            require(all(isinstance(ref, int) and 0 <= ref < len(profiles) for ref in profile_refs), 'Invalid profile reference')
            codes = [CATEGORIES.index(words[record[0]]) for record in outcomes]
            for group, (left, right) in pairs.items():
                il, ir = outcome_refs[left], outcome_refs[right]
                mask = 0
                if il != ir:
                    for k, (before, after) in enumerate(zip(outcomes[il], outcomes[ir])):
                        if before != after:
                            mask |= 1 << k
                # Two little-endian bytes of field changes and one byte containing
                # both outcome classes. IDs are implicit in the verified contiguous range.
                packed_indices[group].extend((mask & 255, mask >> 8, codes[il]*4 + codes[ir]))
        key = 'shard-' + str(first)
        entries.append({'first': first, 'last': last,
                        'sha256': item['sha256'], 'uncompressedBytes': len(data)})
        wrapper(folder, key, base64.b64encode(compressed).decode('ascii'))
        next_id = last + 1
    require(next_id-1 == m['applications'], 'Missing applications')
    indices = {}
    for group, packed in packed_indices.items():
        require(len(packed) == 3*m['applications'], 'Incomplete group index')
        zipped = gzip.compress(packed, compresslevel=9, mtime=0)
        key = 'index-' + group
        wrapper(folder, key, base64.b64encode(zipped).decode('ascii'))
        indices[group] = {'sha256': digest(zipped), 'uncompressedBytes': len(packed)}
    meta = {k: m[k] for k in ('applications', 'shardSize', 'runs', 'sources', 'runSource', 'groups',
                              'sourceFields', 'outcomeFields', 'symbolFields', 'executionProvenance')}
    meta.update(categories=CATEGORIES, fieldNames=FIELD_NAMES, shards=entries, indexes=indices,
                sourceManifestSha256=EXPECTED_MANIFEST)
    wrapper(folder, 'meta', meta)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('cds_checkout', type=Path)
    parser.add_argument('output_folder', type=Path)
    args = parser.parse_args()
    args.output_folder.mkdir(parents=True, exist_ok=True)
    dest = args.output_folder / 'drill-data'
    with tempfile.TemporaryDirectory(dir=args.output_folder) as temp:
        staging = Path(temp) / 'drill-data'
        staging.mkdir()
        build(args.cds_checkout/'site'/'data'/'full', staging)
        if dest.exists():
            staged = {p.name for p in staging.iterdir()}
            require(staged == {p.name for p in dest.iterdir()} and all(
                (dest / name).read_bytes() == (staging / name).read_bytes() for name in staged),
                'Existing drill-data differs. Build the candidate in a new folder.')
        else:
            staging.rename(dest)
    print(f'{len(list(dest.iterdir()))} verified data files in {dest}')


if __name__ == '__main__':
    main()
