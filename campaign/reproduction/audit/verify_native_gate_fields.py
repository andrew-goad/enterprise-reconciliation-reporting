"""Run original Module 1 borrower-profile SQL for every distinct archived application/band combination."""
import argparse
from collections import Counter
import csv
import gzip
import json
from pathlib import Path
import re
import subprocess
import tempfile

from recover_gate_fields import POPULATION, rebuild_gate_fields
from verify_gate_recovery import GATES, PIN, SQL_SHA, MANIFEST_SHA, checked, digest, require


def pg_native(root, pg_bin, work):
    manifest=json.loads(checked(root/'site/data/full/manifest.json',MANIFEST_SHA).read_text())
    sql=checked(next(root.glob('Module_1*/v2.0/src/*.sql')),SQL_SHA).read_text()
    sql=re.sub(r'/\*.*?\*/',' ',sql,flags=re.S)
    sql=re.sub(r'--[^\n]*',' ',sql)
    uniforms=sql[sql.index('uniforms AS ('):sql.index('FROM seeded s')+len('FROM seeded s')]+')'
    start=sql.index('CREATE TEMP TABLE tmp_m1_stage_2_borrower_profile AS')
    stage=sql[start:sql.index('FROM bankruptcy_and_context;',start)+len('FROM bankruptcy_and_context;')]
    cols='application_id text,population_id text,score_band text,expected_util numeric,expected_major boolean,expected_bankruptcy boolean,expected_dq integer,n integer'
    version=subprocess.check_output([str(pg_bin/'postgres'),'--version'],text=True).strip()
    require(re.search(r'PostgreSQL\) 16\.',version),'Use PostgreSQL 16')
    with tempfile.TemporaryDirectory(dir=work,prefix='cds-gates-') as tmp:
        tmp=Path(tmp).resolve()
        db=tmp/'pgdata'
        oracle=tmp/'expected.csv'
        out=tmp/'observed.csv'
        combos=0
        check_rows=0
        with oracle.open('w',newline='') as fp:
            writer=csv.writer(fp)
            for shard in manifest['shards']:
                packed=(root/'site/data/full'/shard['file']).read_bytes()
                require(digest(packed)==shard['sha256'],'Input shard changed')
                sh=json.loads(gzip.decompress(packed))
                for seq,(vectors,indices,_,_) in enumerate(sh['rows'],sh['first']):
                    per_band=Counter(sh['words'][vectors[i][1]] for i in indices)
                    require(sum(per_band.values())==19,'Missing archived sources')
                    for band,weight in per_band.items():
                        # The pinned SQL has a single population_id. A given original
                        # (application, band) therefore yields the same gate values in
                        # every original scenario in which this combination appears.
                        values=rebuild_gate_fields(seq,band,'M1-01')
                        writer.writerow([f'APP-{seq:08d}',POPULATION,band,*[values[k] for k in GATES],weight])
                        combos+=1
                        check_rows+=weight
        require(check_rows==950000,'Incomplete original scenario coverage')
        def quote(path):
            return "'" + str(path).replace("'","''") + "'"
        statement=f"""
            CREATE TEMP TABLE controls ({cols});
            COPY controls FROM {quote(oracle)} CSV;
            CREATE TEMP TABLE tmp_m1_stage_1_population AS WITH
            seeded AS (SELECT controls.*, 20000::numeric AS min_income, 300000::numeric AS max_income,
            0.05::numeric AS min_dti, 0.70::numeric AS max_dti, 0::numeric AS min_utilization,
            0.95::numeric AS max_utilization FROM controls),
            {uniforms} SELECT * FROM uniforms;
            {stage}
            COPY (SELECT count(*), sum(n), sum(n) FILTER (WHERE (utilization_rate,major_derogatory_flag,
            bankruptcy_flag,delinquency_count_12m) IS DISTINCT FROM
            (expected_util,expected_major,expected_bankruptcy,expected_dq)) FROM tmp_m1_stage_2_borrower_profile)
            TO {quote(out)} CSV;
        """
        subprocess.run([str(pg_bin/'initdb'),'-D',str(db),'--encoding','UTF8','--locale','C','-A','trust'],
                       check=True,stdout=subprocess.DEVNULL)
        proc=subprocess.run([str(pg_bin/'postgres'),'--single','-D',str(db),'postgres'],text=True,
                            input=' '.join(statement.splitlines())+'\n',capture_output=True)
        require(not proc.returncode and out.exists(),'Native gate execution failed: '+proc.stderr[-1200:])
        with out.open() as fp:
            count,weighted,wrong=next(csv.reader(fp))
        require(int(count)==combos and int(weighted)==check_rows and not int(wrong or 0),'Native gate discrepancy')
    return {'pass':True,'postgres':version,'source_revision':PIN,'module1_sql_sha256':SQL_SHA,'original_shards':len(manifest['shards']),
            'unique_application_band_combinations':combos,'weighted_original_scenario_inputs':check_rows,
            'gate_fields_per_input':list(GATES),'field_values_covered':4*check_rows,'native_discrepant_scenario_inputs':0,
            'method':'Exact original score band per scenario. Pinned SQL seed expressions and Section 6 borrower-profile SQL executed in a temporary isolated PostgreSQL cluster.'}


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--cds-root',required=True,type=Path)
    p.add_argument('--postgres-bin',required=True,type=Path)
    p.add_argument('--work',type=Path)
    p.add_argument('--output',required=True,type=Path)
    args=p.parse_args()
    require(not args.output.exists(),'Choose a fresh output JSON filename')
    result=pg_native(args.cds_root,args.postgres_bin,args.work)
    args.output.write_text(json.dumps(result,indent=2)+'\n')
    print(json.dumps(result))
