"""Verify the four-page scorecard's examples, table coverage and link destinations (requires pypdf)."""
import argparse
import csv
import json
from pathlib import Path
from pypdf import PdfReader

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("kit",type=Path)
    parser.add_argument("--output",type=Path)
    args=parser.parse_args()
    kit=args.kit
    pdf=PdfReader(kit/"CDS_Campaign_Scorecard.pdf")
    if len(pdf.pages)!=4:
        raise ValueError("Expected four scorecard pages")
    cover=pdf.pages[0].extract_text()
    for label in ["Enterprise reconciliation tool", "CG02", "SAS datasets", "1,410", "989", "779", "210", "8% to 10%", "9.2388%", "$40,245.87", "$40,000", "1,476", "19,067", "$81,625,000", "16,181", "8,808","$65,916,500", "Run your own reconciliation"]:
        if label not in cover:
            raise ValueError(f"Missing cover content: {label}")
    flat = " ".join(cover.split())
    for phrase in ("Two applicants at the same cutoff", "Baseline decline floor was 60.00%",
                   "60.01% still declined both because equality", "At 60.02%, one application went to manual review",
                   "APP-00010877 / moved to review", "APP-00007635 / remained declined",
                   "3,853 Baseline counteroffers citing elevated risk, 989 became full approvals",
                   "was enough for 779 of these 989"):
        if phrase not in flat:
            raise ValueError(f"Missing or inaccurate opening evidence in PDF: {phrase}")
    if flat.index("Two applicants") > flat.index("Why did 1,410"):
        raise ValueError("The two-applicant decision should open the scorecard")
    def links(page):
        return [str(r.get_object()["/A"]["/URI"]) for r in page.get("/Annots",[]) if "/A" in r.get_object() and "/URI" in r.get_object()["/A"]]
    study="https://andrew-goad.github.io/enterprise-reconciliation-reporting/"
    expected_cover={study+"run-your-own.html",study+"documentation.html",study+"campaign-insights.html"}
    for app in ('APP-00010877', 'APP-00007635'):
        expected_cover.add(f'{study}#group=CG02&filter=borderline&side=baseline&rule=decline_min_dti&scope=inside&app={app}')
    for app,outcome in [('APP-00000011','APPROVE'),('APP-00000034','MANUAL_REVIEW'),('APP-00000001','COUNTEROFFER')]:
        expected_cover.add(f'{study}#group=CG02&app={app}&filter=transition&from=COUNTEROFFER&to={outcome}')
    expected_audit={
        study+"#group=CG06&app=APP-00000039&filter=transition&from=MANUAL_REVIEW&to=DECLINE",
        study+"#group=CG18&app=APP-00040465&filter=transition&from=MANUAL_REVIEW&to=COUNTEROFFER",
    }
    if set(links(pdf.pages[1]))!=expected_audit:
        raise ValueError("Audit borrower links differ from their recorded transitions")
    if set(links(pdf.pages[0]))!=expected_cover:
        raise ValueError("Scorecard cover links changed")
    rows=json.loads((kit/"campaign.json").read_text())["groups"]
    with (kit/"Campaign_Scorecard.csv").open(encoding="utf-8-sig",newline="") as f:
        csvrows={r["id"]:r for r in csv.DictReader(f)}
    if len(csvrows)!=len(rows):
        raise ValueError("Scorecard CSV coverage")
    for row in rows:
        for key in ("matched","decision_changed","any_output_changed","gained","lost","net"):
            if int(csvrows[row["id"]][key])!=row[key]:
                raise ValueError(f"Scorecard disagreement in {row['id']}, {key}")
    mechanisms=json.loads((kit/'policy_mechanisms.json').read_text(encoding='utf-8'))['groups']
    drivers=json.loads((kit/'reproduction/all_policy_drivers.json').read_text(encoding='utf-8'))['groups']
    def check_replay(row, driver, count):
        if (int(row['policy_replay_coverage']), driver['count']) != (count,count):
            raise ValueError('Scorecard policy replay coverage discrepancy')
        if count:
            if (row['policy_replay_result'],row['policy_replay_explanation']) != (driver['headline'],driver['detail']):
                raise ValueError('Scorecard replay narrative differs')
            if json.loads(row['policy_replay_patterns']) != driver['patterns'] or sum(d['count'] for d in driver['patterns'])!=count:
                raise ValueError('Policy replay groups differ')
    for gid,row in csvrows.items():
        check_replay(row,drivers[gid]['portfolio'],int(row['matched']))
        proof=mechanisms[gid]['portfolio']
        if (row['policy_rule_summary'],row['policy_rule_detail']) != (proof['headline'],proof['detail']):
            raise ValueError(f'Scorecard policy summary differs for {gid}')
    with (kit/'Decision_Group_Scorecard.csv').open(encoding='utf-8-sig',newline='') as stream:
        group_rows=list(csv.DictReader(stream))
    if len(group_rows)!=320 or len({(r['comparison'],r['baseline'],r['challenger']) for r in group_rows})!=320:
        raise ValueError('Incomplete decision-group scorecard')
    for r in group_rows:
        check_replay(r,drivers[r['comparison']]['cells'][r['baseline']][r['challenger']],int(r['count']))
        if not int(r['count']):
            if r['policy_rule_summary'] != 'No applications followed this transition.' or r['policy_rule_detail']:
                raise ValueError('Empty decision group has an unsupported explanation')
            continue
        proof=mechanisms[r['comparison']]['cells'][r['baseline']][r['challenger']]
        if (r['policy_rule_summary'],r['policy_rule_detail'])!=(proof['headline'],proof['detail']):
            raise ValueError('Decision-group policy evidence differs')
    special=next(r for r in group_rows if (r['comparison'],r['baseline'],r['challenger'])==('CG02','COUNTEROFFER','APPROVE'))
    if not all(n in special['focused_policy_test'] for n in ('989','779','210')):
        raise ValueError('Missing focused CG02 proof')
    targets=[*links(pdf.pages[2]),*links(pdf.pages[3])]
    if set(targets)!={study+"#group="+r["id"] for r in rows}:
        raise ValueError("Scorecard portfolio links")
    result={"pages":4,"first_comparison":"CG02","cover_links":len(expected_cover),"audit_case_links":len(links(pdf.pages[1])),"portfolio_links":len(targets),"portfolio_csv_rows":len(csvrows),"decision_group_csv_rows":len(group_rows)}
    if args.output:args.output.write_text(json.dumps(result,indent=2)+"\n",encoding="utf-8")
    print(result)
if __name__=="__main__":main()
