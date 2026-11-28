"""Exercise format-specific input contracts and mixed reconciliation with real container files."""
import csv
import hashlib
import json
from pathlib import Path
import os
import sqlite3
import tempfile
import unittest
from unittest.mock import patch
from contextlib import closing
from datetime import date,datetime

try:
    import openpyxl
except ImportError:
    openpyxl=None
from reconcile import InputError,reconcile


class SourceFormatTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root=Path(self.temp.name)
        self.config=self.root/"config.json"
        self.config.write_text(json.dumps({"keys":["id"],"decision":"decision","fields":[{"name":"amount","type":"decimal"}],"amount_field":"amount","exclude":["run"]}))
        self.header=["id","decision","amount","run"]
        self.start=[["0001","Counteroffer","20","one"],["0002","Review","","one"]]
        self.end=[["0001","Counteroffer","22","two"],["0002","Decline","0","two"]]
        self.result=self.root/"result"

    def textfile(self,filename,rows,delimiter=",",head=None):
        file=self.root/filename
        with file.open("w",encoding="utf-8-sig",newline="") as f:
            w=csv.writer(f,delimiter=delimiter)
            w.writerow(head or self.header);w.writerows(rows)
        return file

    def dbfile(self,filename,rows,name="results",extra=False):
        file=self.root/filename
        with closing(sqlite3.connect(file)) as db:
            db.execute('CREATE TABLE "'+name.replace('"','""')+'" (id, decision TEXT, amount, run, auxiliary)')
            db.executemany('INSERT INTO "'+name.replace('"','""')+'" VALUES(?,?,?,?,?)',[(*row,b'\x01') for row in rows])
            if extra:db.execute('CREATE TABLE other (id,decision,amount,run)')
            db.commit()
        return file

    def excel(self, rows, extra=False):
        book=openpyxl.Workbook()
        sh=book.active;sh.title="Decisions";sh.append(self.header)
        for row in rows:sh.append(row)
        if extra:book.create_sheet("Notes")
        p=self.root/"decisions.xlsx";book.save(p);book.close()
        return p

    def run_pair(self,a,b,**opts):
        return reconcile(a,b,self.config,self.result,**opts)

    def test_delimited_override_keeps_formatting_and_raw_digest(self):
        data=[["00\t7",'Offer "A"\nnext line',"4.00",""]]
        a=self.textfile("left.tsv",data,"\t")
        b=self.textfile("right.snapshot",data)
        s=self.run_pair(a,b,challenger_format="csv")
        self.assertEqual(s["counts"]["all_fields_stable"],1)
        for side,fmt,path in [("baseline","tsv",a),("challenger","csv",b)]:
            meta=s["sources"][side]
            self.assertEqual((meta["format"],meta["sha256"]),(fmt,hashlib.sha256(path.read_bytes()).hexdigest()))
            self.assertEqual(meta["hash_scope"],"source_file_bytes")

    def test_shared_physical_source_cannot_publish_two_different_versions(self):
        from reconcile import load_source
        a=self.textfile("snapshot.csv",self.start)
        alias=self.root/"also.csv"
        os.link(a,alias)
        def read_and_change(*args,**kwargs):
            result=load_source(*args,**kwargs)
            if args[1]=="baseline":
                self.textfile("snapshot.csv",self.end)
            return result
        with patch("reconcile.load_source",side_effect=read_and_change):
            with self.assertRaisesRegex(InputError,"shared physical source changed"):
                self.run_pair(a,alias)
        self.assertFalse(self.result.exists())
        self.assertEqual(self.run_pair(a,alias)["counts"]["all_fields_stable"],2)

    def test_explicit_or_invalid_selector(self):
        a=self.textfile("left.csv",self.start)
        b=self.dbfile("right.sqlite",self.end,extra=True)
        for opts,msg in [({},"explicitly"),({"challenger_table":"missing"},"Unknown SQLite table"),({"baseline_sheet":"A"},"does not apply")]:
            with self.subTest(opts=opts):
                with self.assertRaisesRegex(InputError,msg):
                    self.run_pair(a,b,**opts)
                self.assertFalse(self.result.exists())
        s=self.run_pair(a,b,challenger_table="results")
        self.assertEqual(s["counts"]["matched"],2)

    def test_readonly_sqlite_and_quoted_table(self):
        a=self.textfile("left.tsv",self.start,"\t")
        b=self.dbfile("fixture.db",self.end,name='year "2026"')
        before=b.read_bytes();s=self.run_pair(a,b,challenger_table='year "2026"')
        self.assertEqual(b.read_bytes(),before)
        self.assertEqual(s["sources"]["challenger"]["hash_scope"],"consistent_sqlite_backup_bytes")
        self.assertEqual((s["counts"]["decision_changed"],s["counts"]["any_field_changed"]),(1,2))
        self.assertEqual(s["sources"]["challenger"]["table"],'year "2026"')

    def test_committed_wal_snapshot_and_common_container(self):
        b=self.dbfile("both.sqlite3",self.start)
        with closing(sqlite3.connect(b)) as writer:
            writer.execute("PRAGMA journal_mode=WAL")
            writer.execute("PRAGMA wal_autocheckpoint=0")
            writer.execute("CREATE TABLE challenger AS SELECT * FROM results")
            writer.execute("UPDATE challenger SET amount=22 WHERE id='0001'");writer.commit()
            writer.execute("UPDATE challenger SET decision='not committed' WHERE id='0002'")
            s=self.run_pair(b,b,baseline_table="results",challenger_table="challenger")
            self.assertEqual((s["counts"]["decision_changed"],s["counts"]["terms_only"]),(0,1))
            self.assertEqual(s["sources"]["baseline"]["sha256"],s["sources"]["challenger"]["sha256"])
            writer.rollback()

    def test_sqlite_binary_and_nonintegral_keys_fail(self):
        a=self.textfile("a.csv",self.start)
        for i,row in enumerate([(1.5,"Review",None,""),(b"1","Review",None,""),("1",b"Review",None,"")]):
            b=self.dbfile(f"{i}.db",[row])
            with self.assertRaisesRegex(InputError,"TEXT or INTEGER|BLOB"):
                self.run_pair(a,b)
            self.assertFalse(self.result.exists())

    @unittest.skipUnless(openpyxl,"install openpyxl to run workbook coverage")
    def test_mixed_real_excel_sqlite_and_same_workbook(self):
        a=self.excel([["0001","Counteroffer",20,"one"],["0002","Review",None,"one"]],extra=True)
        b=self.dbfile("right.db",[["0001","Counteroffer",22,"two"],["0002","Decline",0,"two"]])
        with self.assertRaisesRegex(InputError,"Select one worksheet explicitly"):
            self.run_pair(a,b)
        with self.assertRaisesRegex(InputError,"Unknown worksheet"):
            self.run_pair(a,b,baseline_sheet="Wrong")
        s=self.run_pair(a,b,baseline_sheet="Decisions")
        self.assertEqual(s["sources"]["baseline"]["sheet"],"Decisions")
        self.assertEqual(s["sources"]["baseline"]["sha256"],hashlib.sha256(a.read_bytes()).hexdigest())
        self.assertEqual((s["counts"]["matched"],s["counts"]["decision_changed"],s["counts"]["terms_only"]),(2,1,1))

    @unittest.skipUnless(openpyxl,"install openpyxl to run workbook coverage")
    def test_excel_unformatted_integer_and_date_values(self):
        a=self.excel([[12,"Current",100.0,"old"],[date(2026,5,4),"Review",0,"old"],[datetime(2026,5,7,16,12),"Current",None,"old"]])
        b=self.textfile("right.csv",[["12","Current","100.00","new"],["2026-05-04","Review","0","new"],["2026-05-07T16:12:00","Current","","new"]])
        s=self.run_pair(a,b)
        self.assertEqual(s["counts"]["all_fields_stable"],3)

    @unittest.skipUnless(openpyxl,"install openpyxl to run workbook coverage")
    def test_excel_padded_id_fails_and_does_not_publish(self):
        a=self.excel([[123,"Review",None,""]])
        book=openpyxl.load_workbook(a);book.active["A2"].number_format="00000";book.save(a);book.close()
        b=self.textfile("right.csv",[["00123","Review","",""]])
        with self.assertRaisesRegex(InputError,"leading zeros"):
            self.run_pair(a,b)
        self.assertFalse(self.result.exists())

    @unittest.skipUnless(openpyxl,"install openpyxl to run workbook coverage")
    def test_tracked_formula_errors_and_untracked_formula(self):
        b=self.textfile("right.csv",[["001","Review","0",""]])
        for v in ["=10-10","#DIV/0!"]:
            a=self.excel([["001","Review",v,""]])
            with self.assertRaisesRegex(InputError,"Formula or Excel error"):
                self.run_pair(a,b)
        a=self.excel([["001","Review",0,"=1+2"]])
        self.assertEqual(self.run_pair(a,b)["counts"]["all_fields_stable"],1)

    @unittest.skipUnless(openpyxl,"install openpyxl to run workbook coverage")
    def test_unknown_suffix_corrupt_container_and_untracked_extra_columns(self):
        a=self.textfile("a.unknown",self.start);b=self.textfile("b.csv",self.end)
        with self.assertRaisesRegex(InputError,"unknown source format"):self.run_pair(a,b)
        with self.assertRaisesRegex(InputError,"Unable to read Excel workbook"):self.run_pair(a,b,baseline_format="xlsx")
        a=self.excel([["0001","Review",None,"","unexpected"]])
        with self.assertRaisesRegex(InputError,"last named header"):self.run_pair(a,b)

if __name__=="__main__":
    unittest.main(verbosity=2)
