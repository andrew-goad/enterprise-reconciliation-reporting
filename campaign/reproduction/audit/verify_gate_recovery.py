"""Verify CDS source reconstruction against pinned original artifacts. Python 3.10+."""
import argparse
from collections import Counter
import csv
from decimal import Decimal, InvalidOperation
import gzip
import hashlib
import json
from pathlib import Path

from recover_gate_fields import POPULATION, rebuild_gate_fields

PIN = "ebd2b8e57f26d5ecc879690c1f513e347ce013dc"
SQL_SHA = "ae9875d8f4a23eef2441bb6948ab5d71270bafebb086322d8db67711347e42f4"
REG_SHA = "50da5c6c50764f0e18c5524e04d718cb511d57c2da303b0b57cb438f013bfb04"
MANIFEST_SHA = "f75d8c848d1a285844d796d293eb7ae3b44bcbd8442d0d3282329332d07dc934"
ORIGINALS = {
    "50k_reference": ("Module_1*/v2.0/outputs/*OUTPUT_synthetic_applications.csv",
                      "acb9ff4dc23d5d9b034c419b6545a517dc7879051eb64e5321518f4918d486ce"),
    "19_archived_samples": ("Module_1*/v2.0/outputs/*RANDOM_SAMPLE*.csv",
                            "8b2b6a17f4652bfcb064c3d18a43144f59941ef71f09abda6cc931529048b642"),
}
EXTERNAL_SHA = "6b4710d82d70ccdb1934de431d3cc1b015bb5e705736ab6638359abf03826592"
SOURCE = ('product_type','score_band','credit_score','annual_income','debt_to_income_ratio',
          'requested_amount','monthly_payment_proxy','payment_to_income_ratio','estimated_pd',
          'estimated_lgd','expected_loss_amount')
GATES = ('utilization_rate','major_derogatory_flag','bankruptcy_flag','delinquency_count_12m')


def require(ok, msg):
    if not ok:
        raise ValueError(msg)


def digest(data):
    return hashlib.sha256(data).hexdigest()


def checked(path, expected):
    require(digest(path.read_bytes()) == expected, f"Input identity mismatch: {path.name}")
    return path


def inputs(root, external):
    files = [(label,checked(next(root.glob(glob)),sha)) for label,(glob,sha) in ORIGINALS.items()]
    if external:
        files.append(("original_2026_05_07", checked(external, EXTERNAL_SHA)))
    return files


def source_signature(values):
    prod, band, *nums = values
    return hashlib.sha256((' '.join([prod, band] + [str(Decimal(str(n)).normalize()) for n in nums])).encode()).digest()


def gate_values(row):
    def flag(name):
        value = row[name].lower()
        require(value in ('true','false','t','f'), f"Unexpected boolean value {value!r}")
        return value in ('true','t')
    return (Decimal(row[GATES[0]]),flag(GATES[1]),flag(GATES[2]),int(row[GATES[3]]))


def stable_digest(row, fields):
    values = []
    for key in fields:
        value = row[key]
        if key.endswith('_flag'):
            value = {'t':'true', 'f':'false'}.get(value, value)
        elif value and (value[0].isdigit() or value[0] in '.-+'):
            try:
                value = str(Decimal(value).normalize())
            except InvalidOperation:
                pass  # Dates, identifiers and textual labels retain their exact values.
        values.append(value)
    return digest(json.dumps(values,ensure_ascii=False,separators=(',',':')).encode())


def verify_native_source_columns(root, external, generated, names):
    results = {}
    omitted = {'created_ts','scenario_archived_ts','sample_reason'}
    for label,path in inputs(root,external):
        keys = {}
        with path.open(encoding='utf-8-sig',newline='') as fp:
            rr=csv.DictReader(fp)
            fields=[key for key in rr.fieldnames if key not in omitted]
            native_fields=['base_apr_for_payment_calc' if key=='apr_proxy' else key for key in fields]
            for r in rr:
                src=names[(r['scenario_set_name'],r['scenario_name'])]
                target=keys.setdefault(src,{})
                seq=int(r['application_seq'])
                require(seq not in target,'Duplicate original source row')
                target[seq]=stable_digest(r,fields)
        rows=0
        for src,targets in keys.items():
            with (generated/(src+'.csv')).open(encoding='utf-8',newline='') as fp:
                for r in csv.DictReader(fp):
                    seq=int(r['application_seq'])
                    if seq in targets:
                        require(stable_digest(r,native_fields)==targets.pop(seq),f"Original/native application fields {label}/{src}/{seq}")
                        rows+=1
            require(not targets,'Missing original row in native input')
        results[label]={'original_records':rows,'fields_per_record':len(fields),'matched_cells':rows*len(fields)}
    return results


def verify(root, external, generated):
    checked(next(root.glob('Module_1*/v2.0/src/*.sql')), SQL_SHA)
    reg = checked(next(root.glob('Module_2*/v1.0/outputs/*strategy_run_campaign_registry.csv')), REG_SHA)
    manifest = json.loads(checked(root/'site/data/full/manifest.json', MANIFEST_SHA).read_bytes())
    with reg.open() as fp:
        registry = list(csv.DictReader(fp))
    name_map = {(r['module1_scenario_set_name'],r['module1_scenario_name']):r['module1_run_id'] for r in registry}
    require({r['population_id'] for r in registry} == {POPULATION} and len(name_map) == 19,"Seed namespace or source changed")
    controls = {}
    receipts = {}
    for label,path in inputs(root,external):
        counts = Counter()
        with path.open(encoding='utf-8-sig',newline='') as fp:
            for row in csv.DictReader(fp):
                seq = int(row['application_seq'])
                source = name_map[(row['scenario_set_name'],row['scenario_name'])]
                require(row['population_id']==POPULATION and row['application_id']==f'APP-{seq:08d}', f"{label}: identity")
                reconstructed = rebuild_gate_fields(seq,row['score_band'],source)
                require(tuple(reconstructed[k] for k in GATES)==gate_values(row),f"{label}: gates {source}/{seq}")
                sig = source_signature(row[k] for k in SOURCE)
                if (seq,source) in controls:
                    require(sig==controls[seq,source],f"{label}: original source files conflict for {source}/{seq}")
                controls[seq,source]=sig
                counts[source]+=1
        if label=='50k_reference':
            require(counts=={'M1-01':50000},label)
        elif label=='19_archived_samples':
            require(counts==dict.fromkeys(manifest['sources'],500),label)
        else:
            require(counts=={'M1-01':50000,'M1-02':50000},label)
        receipts[label]={"rows":sum(counts.values()),"per_source":dict(sorted(counts.items())),"sha256":digest(path.read_bytes())}
    files={}
    source_count=Counter()
    distinct_bands=Counter()
    native_readers={}
    try:
        if generated:
            for src in manifest['sources']:
                files[src]=(generated/(src+'.csv')).open(encoding='utf-8',newline='')
                native_readers[src]=csv.DictReader(files[src])
        next_seq=1
        original_keys=0
        for entry in manifest['shards']:
            packed=(root/'site/data/full'/entry['file']).read_bytes()
            require(digest(packed)==entry['sha256'],"Shard checksum changed")
            raw=gzip.decompress(packed)
            require(digest(raw)==entry['uncompressedSha256'],"Uncompressed shard checksum changed")
            sh=json.loads(raw,parse_float=Decimal)
            require(sh['first']==next_seq==entry['first'],"Discontinuous shard sequence")
            for values, index, _, _ in sh['rows']:
                seq=next_seq
                bands=set()
                require(len(index)==len(manifest['sources']),"Missing source")
                decoded={}
                for src,idx in zip(manifest['sources'],index):
                    if idx not in decoded:
                        prodid,bandid,*nums=values[idx]
                        decoded[idx]=(sh['words'][prodid],sh['words'][bandid],*nums)
                    projected=decoded[idx]
                    bands.add(projected[1])
                    if (seq,src) in controls:
                        require(controls.pop((seq,src))==source_signature(projected),f"Original/packed fields {src}/{seq}")
                        original_keys+=1
                    if generated:
                        row=next(native_readers[src],None)
                        require(row and row['application_id']==f'APP-{seq:08d}' and row['population_id']==POPULATION,
                                f"Native identity {src}/{seq}")
                        require(name_map[(row['scenario_set_name'],row['scenario_name'])]==src,'Native source ID')
                        require(tuple(row[k] for k in SOURCE[:2])==projected[:2]
                                and all(Decimal(row[k])==v for k,v in zip(SOURCE[2:],projected[2:])),
                                f"Native/packed source projection {src}/{seq}")
                        recovered=rebuild_gate_fields(seq,projected[1],src)
                        require(tuple(recovered[k] for k in GATES)==gate_values(row),f"Native gate mismatch {src}/{seq}")
                    source_count[src]+=1
                distinct_bands[len(bands)]+=1
                next_seq+=1
        require(not controls and next_seq==50001 and set(source_count.values())=={50000},"Source coverage")
        if generated:
            require(all(next(r,None) is None for r in native_readers.values()),'Native input has extra rows')
    finally:
        for fp in files.values():fp.close()
    wide=verify_native_source_columns(root,external,generated,name_map) if generated else {}
    return {'pass':True,'source_revision':PIN,'model_sha256':SQL_SHA,'registry_sha256':REG_SHA,'manifest_sha256':MANIFEST_SHA,
            'original_csv_controls':receipts,'native_original_column_comparison':wide,'original_unique_source_keys_reconciled_to_shards':original_keys,
            'archived_scenarios':len(source_count),'archived_shards':len(manifest['shards']),
            'source_observations':sum(source_count.values()),'applications_by_number_of_distinct_source_bands':dict(sorted(distinct_bands.items())),
            'native_regeneration_verified':bool(generated),'original_source_projection_fields':list(SOURCE),
            'recovered_fields':list(GATES),'native_rows_reconciled_per_source':dict(sorted(source_count.items())) if generated else {},
            'native_projection_and_gate_cells_compared':sum(source_count.values())*(len(SOURCE)+len(GATES)) if generated else 0}


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--cds-root',type=Path,required=True)
    parser.add_argument('--original-may7',type=Path,help='Optional owner-retained two-scenario original CSV')
    parser.add_argument('--generated',type=Path,help='Optional separate 19-file output of regenerate_module1_inputs.py')
    parser.add_argument('--output',type=Path,required=True)
    args=parser.parse_args()
    require(not args.output.exists(),'Choose a fresh output JSON filename')
    result=verify(args.cds_root,args.original_may7,args.generated)
    args.output.write_text(json.dumps(result,indent=2)+'\n')
    print(result['source_observations'],'source observations,',result['original_unique_source_keys_reconciled_to_shards'],'original control keys')
