"""Regression suite for the local two-file operator. Run python test_reconcile.py [--receipt validation.json]."""
import argparse
from collections import Counter
import csv
from hashlib import sha256
from html.parser import HTMLParser
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

from reconcile import InputError, reconcile

HOME = Path(__file__).resolve().parent


def file_rows(path):
    with path.open(encoding="utf-8", newline="") as stream:
        return list(csv.DictReader(stream))


def csv_file(path, header, rows):
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer=csv.writer(stream)
        writer.writerow(header)
        writer.writerows(rows)


class Links(HTMLParser):
    def __init__(self):
        super().__init__()
        self.links=[]
    def handle_starttag(self, tag, attrs):
        at=dict(attrs)
        if tag=="a" and at.get("href") and not at["href"].startswith("#"):
            self.links.append(at["href"])


class ReconciliationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.folder = Path(self.tmp.name)
        self.baseline,self.challenger,self.config = [self.folder/name for name in ("baseline.csv","challenger.csv","config.json")]
        for target in (self.baseline,self.challenger,self.config):
            shutil.copyfile(HOME/"example"/target.name,target)
        self.out=self.folder/"out"

    def run_pair(self):
        return reconcile(self.baseline,self.challenger,self.config,self.out)

    def simple(self, old, new, config=None, head=("id","decision","amount","reason")):
        csv_file(self.baseline,head,old)
        csv_file(self.challenger,head,new)
        settings={"keys":["id"],"decision":"decision","fields":[{"name":"amount","type":"decimal"},"reason"],"amount_field":"amount","reason_field":"reason"} if config is None else config
        self.config.write_text(json.dumps(settings),encoding="utf-8")

    def check_failure(self, message):
        old_inputs={p:p.read_bytes() for p in (self.baseline,self.challenger,self.config)}
        with self.assertRaisesRegex((InputError,csv.Error,ValueError), message):
            self.run_pair()
        self.assertFalse(self.out.exists())
        self.assertFalse(list(self.folder.glob(".reconcile-*")))
        self.assertFalse(list(self.folder.glob(".*.reconcile.lock")))
        self.assertEqual(old_inputs,{p:p.read_bytes() for p in old_inputs})

    def test_sample_counts_details_and_linked_members(self):
        report=self.run_pair()
        self.assertEqual(report["counts"],{"matched":5,"baseline_only":1,"challenger_only":1,"decision_changed":2,
            "any_field_changed":3,"terms_only":1,"all_fields_stable":2,"baseline_rows":6,"challenger_rows":6})
        self.assertEqual(report["status"],"completed_with_unmatched")
        apps=file_rows(self.out/"applications.csv")
        changes=file_rows(self.out/"field_changes.csv")
        self.assertEqual(len(changes),7)
        self.assertEqual(Counter(r["field"] for r in changes),{"decision":2,"reason":2,"amount":3})
        self.assertEqual({r["key.application_id"]:r["presence"] for r in apps if r["presence"]!="matched"},{"A-006":"baseline_only","A-007":"challenger_only"})
        self.assertTrue(all(r["decision_changed"]=="" for r in apps if r["presence"]!="matched"))
        self.assertEqual(sum(row["any_field_changed"]=="1" for row in apps),3)
        groups=file_rows(self.out/"decision_groups.csv")
        self.assertEqual(len(groups),5)
        seen=set()
        for g in groups:
            members=file_rows(self.out/g["members_file"])
            self.assertEqual(len(members),int(g["matched"]))
            self.assertEqual(int(g["baseline_decision_matched"]),sum(a["baseline.decision"]==g["baseline_decision"] and a["presence"]=="matched" for a in apps))
            for row in members:
                self.assertNotIn(row["key.application_id"],seen)
                seen.add(row["key.application_id"])
                self.assertEqual((row["baseline.decision"],row["challenger.decision"]),(g["baseline_decision"],g["challenger_decision"]))
        self.assertEqual(len(seen),5)
        page=Links()
        page.feed((self.out/"report.html").read_text())
        self.assertTrue(all((self.out/h).is_file() for h in page.links))
        group=next(row for row in groups if row["baseline_decision"]=="Review" and row["challenger_decision"]=="Decline")
        self.assertEqual((group["baseline_amount_total"],group["challenger_amount_total"],group["amount_populated"],group["both_amounts_present"]),("","0.00","1","0"))
        same=next(row for row in groups if row["baseline_decision"]==row["challenger_decision"]=="Counteroffer")
        self.assertEqual((same["amount_delta_on_both_present"],same["all_fields_stable"]),("-4000.00","0"))
        self.assertEqual(report["sources"]["baseline"]["sha256"],sha256(self.baseline.read_bytes()).hexdigest())

    def test_changed_drill_and_reason_representative(self):
        old = [("A-003", "Counteroffer", "20000", "Product cap"),
               ("A-001", "Counteroffer", "20000", "Product cap")]
        new = [("A-001", "Counteroffer", "20000", "Product cap"),
               ("A-003", "Counteroffer", "16000", "Product cap")]
        self.simple(old, new)
        self.run_pair()
        group, = file_rows(self.out / "decision_groups.csv")
        self.assertEqual((group["example_key"], group["amount_delta_on_both_present"]),
                         ('["A-001"]', "-4000.00"))
        html = (self.out / "report.html").read_text()
        changed = html.split('Inspect a changed record · id = A-003</summary>')[1].split("</details>")[0]
        self.assertIn('<th scope="row">amount</th><td>20000</td><td>16000</td>', changed)
        self.assertIn("Inspect the representative record · id = A-001", html)

    def test_stable_and_changed_examples_without_reasons(self):
        config = {"keys": ["id"], "decision": "decision", "fields": [{"name": "amount", "type": "decimal"}]}
        old = [("C", "Approve", "10"), ("B", "Approve", "10"), ("A", "Hold", ".50")]
        new = [("A", "Hold", "0.5"), ("C", "Approve", "12"), ("B", "Approve", "11")]
        self.simple(old, new, config, ("id", "decision", "amount"))
        self.run_pair()
        html = (self.out / "report.html").read_text()
        self.assertEqual(html.count("Inspect a changed record"), 1)
        self.assertEqual(html.count("Inspect the representative record"), 1)
        self.assertIn("Inspect a changed record · id = B", html)
        self.assertIn("Inspect the representative record · id = A", html)

    def test_significant_whitespace_is_visible_only_in_reading_views(self):
        old = [("01", "Approve", "100", "Met cutoff"), ("02", "Approve", "100", "Met cutoff")]
        new = [old[0], ("02", "Approve ", "100", "  <cap>{old}\t")]
        self.simple(old, new)
        self.run_pair()
        html = (self.out / "report.html").read_text()
        padding = '<span class="whitespace">[trailing space]</span>'
        self.assertIn("<h3>Approve → Approve" + padding + "</h3>", html)
        self.assertIn("<h3>Approve → Approve</h3>", html)
        self.assertIn(">Approve → Approve" + padding + "</a>", html)
        self.assertIn("<td>Approve</td><td>Approve" + padding + "</td>", html)
        self.assertIn('[leading 2 spaces]</span>&lt;cap&gt;{old}<span class="whitespace">[trailing tab]', html)
        group = next(g for g in file_rows(self.out / "decision_groups.csv") if g["any_field_changed"] == "1")
        self.assertEqual(group["challenger_decision"], "Approve ")
        self.assertIn("finished at 'Approve '", group["narrative"])
        self.assertEqual(file_rows(self.out / "field_changes.csv")[0]["challenger_value"], "Approve ")
        self.assertEqual(file_rows(self.out / group["members_file"])[0]["challenger.reason"], "  <cap>{old}\t")

    def test_source_key_and_label_fidelity(self):
        self.simple([("001","review","0","x")],[("1","Review","0","x")])
        r=self.run_pair()
        self.assertEqual(r["status"],"completed_without_matches")
        self.assertEqual(r["counts"]["matched"],0)
        self.assertEqual(file_rows(self.out/"decision_groups.csv"),[])
        self.assertEqual(len(file_rows(self.out/"applications.csv")),2)

    def test_composite_keys_mapped_headers_and_exclusions(self):
        csv_file(self.baseline,["acct","month","state","run","aux"],[("a","Jan","review","1","?"),("a","Feb","review","1","?")])
        csv_file(self.challenger,["key","month","state","run"],[("a","Feb","Review","2"),("a","Jan","review","2")])
        self.config.write_text(json.dumps({"keys":[{"name":"acct","baseline":"acct","challenger":"key"},"month"],
            "decision":"state","exclude":["run","old-only"]}))
        r=self.run_pair()
        self.assertEqual((r["counts"]["matched"],r["counts"]["decision_changed"]),(2,1))
        self.assertEqual(r["sources"]["baseline"]["unconfigured_headers"],["aux"])
        self.assertEqual(r["sources"]["challenger"]["declared_exclusions_absent"],["old-only"])
        self.assertEqual(len(file_rows(self.out/"field_changes.csv")),1)

    def test_decimal_precision_without_rounding(self):
        a="90071992547409939347239233.19"
        b="90071992547409939347239233.18"
        self.simple([("1","A",a,"s"),("2","A","0.10","s")],[("1","A",b,"s"),("2","A",".1000","s")])
        self.run_pair()
        g=file_rows(self.out/"decision_groups.csv")[0]
        self.assertEqual((g["baseline_amount_total"],g["challenger_amount_total"],g["amount_delta_on_both_present"]),
            ("90071992547409939347239233.29","90071992547409939347239233.28","-0.01"))
        self.assertEqual(g["amount_changed"],"1")

    def test_configured_null_and_original_numeric_formats(self):
        self.simple([("a","A","NULL","x"),("b","A","0","x")],[("a","A","","x"),("b","A","NULL","x")])
        s=json.loads(self.config.read_text());s["null_values"]=["NULL"];self.config.write_text(json.dumps(s))
        self.run_pair()
        diffs=file_rows(self.out/"field_changes.csv")
        self.assertEqual([(d["baseline_value"],d["challenger_value"]) for d in diffs],[("0","NULL")])

    def test_multiline_quotes_unicode_and_html_escaping(self):
        value='A & B, "conditional"\nsecond line'
        self.simple([("01","<decision>",".01",value)],[("01","<decision>","0.01",value)])
        self.run_pair()
        self.assertEqual(file_rows(self.out/"applications.csv")[0]["baseline.reason"],value)
        html=(self.out/"report.html").read_text(encoding="utf-8")
        self.assertIn("&lt;decision&gt;",html)
        self.assertNotIn("<decision>",html)

    def test_ties_and_filtered_member_capacity(self):
        base=[(str(i),f"d{i}","1","a") for i in range(20)]
        late=[("z1","d0","1","b"),("z2","d1","1","a")]
        self.simple(base+late,base+late)
        self.run_pair()
        g=file_rows(self.out/"decision_groups.csv")[0]
        self.assertEqual(g["baseline_decision"],"d0")
        self.assertEqual(g["reason_tie_count"],"2")
        self.assertEqual(g["reason_count"],"1")
        self.assertEqual(len(file_rows(self.out/g["members_file"])),2)

    def test_empty_files_with_headers(self):
        self.simple([],[])
        r=self.run_pair()
        self.assertEqual(r["status"],"completed_without_matches")
        self.assertEqual(file_rows(self.out/"applications.csv"),[])
        self.assertTrue((self.out/"report.html").exists())

    def test_duplicate_and_blank_keys(self):
        for case,rows,expected in [("repeat",[("a","A","1","a"),("a","B","1","a")],"duplicate key"),
                                  ("blank",[("   ","A","1","a")],"missing key")]:
            with self.subTest(case=case):
                self.simple(rows,[]);self.check_failure(expected)

    def test_bad_decisions_and_input_schema(self):
        for case,rows,header,msg in [("blank decision",[("a","","1","a")],["id","decision","amount","reason"],"missing decision"),
                ("duplicate header",[],["id","decision","amount","amount"],"duplicate CSV headers"),
                ("missing header",[],["id","decision","amount"],"required columns missing"),
                ("short record",[("a","A")],["id","decision","amount","reason"],"expected 4"),
                ("long record",[("a","A","","s","extra")],["id","decision","amount","reason"],"expected 4")]:
            with self.subTest(case=case):
                self.simple(rows,[],head=header);self.check_failure(msg)

    def test_bad_amounts(self):
        for amount in ["12.001","NaN","1,000","1e8"]:
            with self.subTest(amount=amount):
                self.simple([("a","A",amount,"a")],[]);self.check_failure("fraction of a cent|invalid decimal")

    def test_overlapping_fields_and_bad_roles(self):
        for cfg,error in [({"keys":["id"],"decision":"id"},"assigned twice"),
                          ({"keys":["id"],"decision":"d","amount_field":"d"},"amount_field"),
                          ({"keys":["id"],"decision":"d","fiields":[]},"Unrecognized")]:
            self.config.write_text(json.dumps(cfg));self.check_failure(error)

    def test_preserves_existing_outputs_and_input_on_retry(self):
        self.run_pair();before={p.relative_to(self.out):p.read_bytes() for p in self.out.rglob("*") if p.is_file()}
        self.challenger.write_text("bad\n")
        with self.assertRaisesRegex(InputError,"already exists"):
            self.run_pair()
        self.assertEqual(before,{p.relative_to(self.out):p.read_bytes() for p in self.out.rglob("*") if p.is_file()})
        with self.assertRaisesRegex(InputError,"already exists"):
            reconcile(self.baseline,self.challenger,self.config,self.baseline)

    def test_cli_rejects_bad_config_without_touching_output(self):
        self.config.write_text('{"keys":["id"],"keys":["other"]}')
        p=subprocess.run([sys.executable,str(HOME/"reconcile.py"),"--config",str(self.config),"--baseline",str(self.baseline),
                          "--challenger",str(self.challenger),"--output",str(self.out)],capture_output=True,text=True)
        self.assertNotEqual(p.returncode,0)
        self.assertIn("Duplicate JSON property",p.stderr)
        self.assertFalse(self.out.exists())

    def test_reserved_output_fails_without_altering_other_job(self):
        lock=self.folder/".out.reconcile.lock"
        lock.write_text("other")
        with self.assertRaisesRegex(InputError,"reserved"):
            self.run_pair()
        self.assertEqual(lock.read_text(),"other")
        self.assertFalse(self.out.exists())


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--receipt",type=Path)
    args=parser.parse_args()
    tests=unittest.defaultTestLoader.loadTestsFromTestCase(ReconciliationTests)
    names=[t._testMethodName for t in tests]
    result=unittest.TextTestRunner(verbosity=2).run(tests)
    if result.wasSuccessful() and args.receipt:
        args.receipt.write_text(json.dumps({"status":"passed","tests":result.testsRun,"scenarios":names},indent=2)+"\n",encoding="utf-8")
    raise SystemExit(0 if result.wasSuccessful() else 1)
