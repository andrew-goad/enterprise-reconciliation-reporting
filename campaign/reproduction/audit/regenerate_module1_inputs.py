"""Recreate the 19 synthetic CDS input tables from pinned SQL in an isolated PostgreSQL 16 cluster."""
import argparse
import csv
import re
import subprocess
import tempfile
from pathlib import Path
from decimal import Decimal

from verify_gate_recovery import REG_SHA, SQL_SHA, checked, require

CHAT_SHA = '7c28f4929769f1b2035c3c447b0ec9dbf69a5b9aa43064d4f68038503d413173'
FAMILIES = {
    'CREDIT_BOX_BASELINE_REFERENCE': 'pct_super_prime pct_prime pct_near_prime pct_subprime pct_deep_subprime',
    'PORTFOLIO_MIX_BASELINE_REFERENCE': 'pct_mortgage pct_revolving pct_auto pct_personal_loan pct_heloc',
    'EXPOSURE_BASELINE_REFERENCE': 'max_personal_amt max_auto_amt max_revolving_amt max_heloc_amt max_mortgage_amt',
    'LGD_BASELINE_REFERENCE': 'lgd_mortgage lgd_auto lgd_personal lgd_revolving lgd_heloc',
}
RATES = {'RATE_UP_200BP':200,'RATE_UP_300BP':300,'RATE_DOWN_200BP':-200}


def numeric_settings(notes):
    lines = notes.splitlines()
    parameters = {}
    for (family, fields), start, stop in zip(FAMILIES.items(), (1175,1184,1785,1193), (1180,1189,1790,1198)):
        keys = fields.split()
        for line in lines[start:stop]:
            cells = [x.strip() for x in line.strip('|').split('|')]
            if not cells[0].startswith('`'):
                continue
            name = cells[0].strip('`')
            if family == 'EXPOSURE_BASELINE_REFERENCE':
                values = [x.replace(',', '') for x in cells[2:11:2]]
            else:
                values = [str(Decimal(x.removesuffix('%')) / 100) for x in cells[1:6]]
            require(len(keys) == len(values) == 5 and name not in parameters, 'Scenario table shape or order changed')
            parameters[name] = dict(zip(keys, values))
        parameters.setdefault(family, {})
    require(len(parameters) == 15, 'Expected 15 configured scenarios')
    return parameters


def quoted(value):
    return "'" + str(value).replace("'", "''") + "'"


def regenerate(root, pg_bin, output):
    sql = checked(next(root.glob('Module_1*/v2.0/src/*.sql')),SQL_SHA).read_text()
    registry = checked(next(root.glob('Module_2*/v1.0/outputs/*strategy_run_campaign_registry.csv')), REG_SHA)
    notes = checked(root/'Chat_History/Conversations/C038/Part_64.md', CHAT_SHA).read_text()
    variants = numeric_settings(notes)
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
