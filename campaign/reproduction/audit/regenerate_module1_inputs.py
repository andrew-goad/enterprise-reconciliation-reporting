"""Recreate the 19 synthetic CDS input tables from pinned SQL in an isolated PostgreSQL 16 cluster."""
import argparse
import csv
import json
import re
import subprocess
import tempfile
from pathlib import Path
from decimal import Decimal

from verify_gate_recovery import REG_SHA, SQL_SHA, checked, require

# Curated numeric input, compared exactly with the original pinned parser.
SETTINGS_SHA = '00c0eba4e02e4c861ca4bad693c2d6ae41eee289db3f5bb20dae72f2f1e9f557'
RATES = {'RATE_UP_200BP':200,'RATE_UP_300BP':300,'RATE_DOWN_200BP':-200}


def numeric_settings(path=None):
    path = Path(path) if path else Path(__file__).with_name('scenario_settings.json')
    receipt = json.loads(checked(path, SETTINGS_SHA).read_text(encoding='utf-8'))
    require(receipt['schema'] == 1 and receipt['source_revision'] ==
            'ebd2b8e57f26d5ecc879690c1f513e347ce013dc', 'Scenario fixture source changed')
    parameters = receipt['settings']
    require(len(parameters) == 15 and sum(len(v) for v in parameters.values()) == 60,
            'Expected 15 mappings and 60 numeric scenario values')
    # Preserve numeric strings, including the three empty default mappings.
    for settings in parameters.values():
        for value in settings.values():
            require(isinstance(value, str) and Decimal(value).is_finite(),
                    'Scenario values must be finite numeric strings')
    return parameters


def quoted(value):
    return "'" + str(value).replace("'", "''") + "'"


def regenerate(root, pg_bin, output):
    sql = checked(next(root.glob('Module_1*/v2.0/src/*.sql')),SQL_SHA).read_text()
    registry = checked(next(root.glob('Module_2*/v1.0/outputs/*strategy_run_campaign_registry.csv')), REG_SHA)
    variants = numeric_settings()
    with registry.open() as fp:
        source = {r['module1_run_id']:(r['module1_scenario_set_name'],r['module1_scenario_name']) for r in csv.DictReader(fp)}
    require(len(source)==19, 'Expected 19 distinct archived source scenarios')
    # Preserve the complete application-generation SQL including its validation block.
    # After the synthetic_applications materialization the source builds optional indexes
    # and run-archive diagnostics. They are outside this readback of generated inputs.
    sql = re.sub(r'/\*.*?\*/',' ',sql,flags=re.S)
    sql = re.sub(r'--[^\n]*',' ',sql)
    sql = sql[:sql.index('CREATE INDEX IF NOT EXISTS idx_synth_app_product')]
    version = subprocess.check_output([str(pg_bin/'postgres'),'--version'],text=True).strip()
    require(re.search(r'PostgreSQL\) 16\.',version), 'Use PostgreSQL 16 for this pinned replay')
    require(not output.exists(),'Choose a new output directory')
    if not output.parent.is_dir():
        raise ValueError('Output parent directory must exist')
    with tempfile.TemporaryDirectory(prefix='cds-m1-replay-',dir=output.parent) as scratch:
        work=Path(scratch)
        db=work/'pgdata'
        stage=work/'generated'
        stage.mkdir()
        subprocess.run([str(pg_bin/'initdb'),'-D',str(db),'--encoding','UTF8','--locale','C','-A','trust'],
                       check=True,stdout=subprocess.DEVNULL)
        for source_id,(family,name) in sorted(source.items()):
            options={'scenario_name':quoted(name),'scenario_set_name':quoted(family)}
            if name in RATES:
                options['rate_shift_bps']=RATES[name]
            elif name!='BASELINE_V2':
                options.update(variants[name])
            update='UPDATE tmp_module1_params SET '+', '.join(f'{k}={v}' for k,v in options.items())+'; '
            single_line=' '.join(sql.replace('DO $$',update+'DO $$',1).splitlines())
            dest=stage/(source_id+'.csv')
            single_line+=f' COPY (SELECT * FROM credit_decisioning_sim.synthetic_applications ORDER BY application_seq) TO {quoted(dest)} CSV HEADER;'
            # Single-user execution avoids dependencies on a running server, user credentials or a port.
            run=subprocess.run([str(pg_bin/'postgres'),'--single','-D',str(db),'postgres'],
                               input=single_line+'\n',text=True,capture_output=True)
            if run.returncode or not dest.is_file() or ' ERROR: ' in run.stderr:
                raise ValueError(f'{source_id} could not be generated: {run.stderr[-1800:]}')
            print(f'{source_id} {name}',flush=True)
        stage.rename(output)


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--cds-root',required=True,type=Path)
    p.add_argument('--postgres-bin',required=True,type=Path,help='Directory containing postgres and initdb')
    p.add_argument('--output',required=True,type=Path,help='Fresh output folder; leave about 1 GB free')
    args=p.parse_args()
    regenerate(args.cds_root.resolve(),args.postgres_bin.resolve(),args.output.resolve())
