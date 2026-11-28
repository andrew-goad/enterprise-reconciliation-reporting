"""Check retained temporal precision through genuine file inputs and the published report."""
import csv
from datetime import datetime
import json
from pathlib import Path
import struct
import tempfile
import unittest
from zipfile import ZipFile

try:
    import openpyxl
except ImportError:
    openpyxl = None
try:
    import pyreadstat
except ImportError:
    pyreadstat = None

from reconcile import reconcile


class TemporalPrecision(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def compare(self, left, right, label, keys, decision, fields):
        cfg = self.root / "config.json"
        cfg.write_text(json.dumps({"keys": keys, "decision": decision, "fields": fields}))
        out = self.root / label
        counts = reconcile(left, right, cfg, out)["counts"]
        with (out / "applications.csv").open(newline="") as stream:
            return counts, list(csv.DictReader(stream))

    def check_roles(self, left, right, label, id_field, decision, timestamps, total):
        counts, rows = self.compare(left, right, label + "-tracked", [id_field], decision, timestamps)
        self.assertEqual((counts["matched"], counts["terms_only"], counts["all_fields_stable"]), (total, 1, total - 1))
        changed = [row for row in rows if row["any_field_changed"] == "1"]
        self.assertEqual(len(changed), 1)
        self.assertEqual(set(json.loads(changed[0]["changed_fields"])), set(timestamps))
        for field in timestamps:
            counts, _ = self.compare(left, right, label + "-key-" + field, [id_field, field], decision, [])
            self.assertEqual((counts["matched"], counts["baseline_only"], counts["challenger_only"]), (total - 1, 1, 1))
        return changed[0]

    @unittest.skipUnless(pyreadstat, "install pyreadstat==1.3.2 for real SAS files")
    def test_sas7bdat_fractional_datetime_and_time(self):
        fixture = Path(__file__).parent / "fixtures/sas/sample.sas7bdat"
        source = fixture.read_bytes()
        raw, _ = pyreadstat.read_sas7bdat(fixture, output_format="dict", disable_datetime_conversion=True)
        files = []
        for label, fraction in [("a", 0.25), ("b", 0.75)]:
            data = bytearray(source)
            # This genuine five-observation SAS fixture stores one 56-byte row per observation.
            # Populate the last row's missing times equally so all keys are defined for this test.
            for field in ("dtime", "mytime"):
                scalar = raw[field][0]
                packed = struct.pack("<d", scalar)
                self.assertEqual(source.count(packed), 1)
                start = source.index(packed)
                struct.pack_into("<d", data, start, scalar + fraction)
                struct.pack_into("<d", data, start + 4 * 56, scalar)
            out = self.root / (label + ".sas7bdat")
            out.write_bytes(data)
            stored, _ = pyreadstat.read_sas7bdat(out, output_format="dict", disable_datetime_conversion=True)
            for field in ("dtime", "mytime"):
                self.assertEqual(stored[field], [raw[field][0]+fraction, *raw[field][1:-1], raw[field][0]])
            files.append(out)
        row = self.check_roles(*files, "native", "mychar", "mylabl", ["dtime", "mytime"], 5)
        self.assertEqual(row["baseline.dtime"], "2018-05-06T10:10:10.250000")
        self.assertEqual(row["challenger.mytime"], "10:10:10.750000")

    @unittest.skipUnless(pyreadstat, "install pyreadstat==1.3.2 for real SAS files")
    def test_xport_formats_and_fractional_time(self):
        # Patch two stored IBM floats in the distributed single-member transport.
        # Finite normalized IBM values store seven fraction bytes after a base-16 exponent.
        source = (Path(__file__).parent / "fixtures/sas/sample.xpt").read_bytes()
        start = source.index(b"HEADER RECORD*******OBS     ") + 80
        files = []
        for label, fraction in [("a", 1), ("b", 3)]:
            data = bytearray(source)
            for offset in (17, 41):
                pos = start + offset
                scalar = int.from_bytes(source[pos:pos + 8], "big")
                exponent = (source[pos] & 127) - 64
                delta = fraction * (1 << (54 - 4 * exponent))  # a quarter second per unit
                data[pos:pos + 8] = (scalar + delta).to_bytes(8, "big")
                data[pos+4*49:pos+4*49+8] = source[pos:pos+8]
            out = self.root / (label + ".xpt")
            out.write_bytes(data)
            files.append(out)
        row = self.check_roles(*files, "xport", "MYCHAR", "MYLABL", ["DTIME", "MYTIME"], 5)
        self.assertEqual(row["baseline.MYTIME"], "10:10:10.250000")
        self.assertEqual(row["challenger.DTIME"], "2018-05-06T10:10:10.750000")

    @unittest.skipUnless(pyreadstat, "install pyreadstat==1.3.2 for real SAS files")
    def test_xport_unrepresentable_low_bit_names_field_and_stops(self):
        fixture = Path(__file__).parent / "fixtures/sas/sample.xpt"
        data = bytearray(fixture.read_bytes())
        pos = data.index(b"HEADER RECORD*******OBS     ") + 80 + 17
        data[pos + 7] += 1  # one genuine low-order IBM mantissa bit lost by the double reader
        right = self.root / "extra-bit.xpt"
        right.write_bytes(data)
        for source in (fixture, right):
            raw, _ = pyreadstat.read_xport(source, disable_datetime_conversion=True, output_format="dict")
            self.assertEqual(raw["DTIME"][0], 1841220610.0)
        with self.assertRaisesRegex(ValueError, r"field 'DTIME', observation 1.*precision"):
            self.compare(fixture, right, "unsafe", ["MYCHAR"], "MYLABL", ["DTIME"])
        self.assertFalse((self.root / "unsafe").exists())

    def workbook(self, label, value, fmt=None, iso=False):
        book = openpyxl.Workbook(iso_dates=iso)
        sheet = book.active
        sheet.append(["id", "decision", "when"])
        sheet.append(["00047", "review", value])
        if fmt:
            sheet["C2"].number_format = fmt
        path = self.root / (label + ".xlsx")
        book.save(path)
        book.close()
        return path

    @unittest.skipUnless(openpyxl, "install openpyxl for XLSX")
    def test_excel_numeric_serials_below_millisecond(self):
        left, right = [self.workbook(str(us), datetime(2024, 9, 19, 12, 0, 0, us)) for us in (100, 400)]
        row = self.check_roles(left, right, "excel", "id", "decision", ["when"], 1)
        self.assertEqual((row["baseline.when"], row["challenger.when"]),
                         ("2024-09-19T12:00:00.000100224", "2024-09-19T12:00:00.000400032"))
        counts, _ = self.compare(left, left, "identical", ["id", "when"], "decision", [])
        self.assertEqual(counts["all_fields_stable"], 1)

    @unittest.skipUnless(openpyxl, "install openpyxl for XLSX")
    def test_excel_iso_timestamp_literal_precision(self):
        left = self.workbook("iso-left", datetime(2024, 9, 19, 12, 0, 0, 1000), iso=True)
        right = self.root / "iso-right.xlsx"
        with ZipFile(left) as src, ZipFile(right, "w") as dest:
            for member in src.infolist():
                value = src.read(member)
                if member.filename == "xl/worksheets/sheet1.xml":
                    self.assertIn(b"T12:00:00.001", value)
                    value = value.replace(b"T12:00:00.001", b"T12:00:00.001000150")
                dest.writestr(member, value)
        row = self.check_roles(left, right, "iso", "id", "decision", ["when"], 1)
        self.assertEqual(row["challenger.when"], "2024-09-19T12:00:00.00100015")

    @unittest.skipUnless(openpyxl, "install openpyxl for XLSX")
    def test_unknown_calendar_refuses_named_field_and_preserves_prior_report(self):
        left = self.workbook("valid", 59.5, "yyyy-mm-dd hh:mm:ss")
        bad = self.workbook("invalid", 60.5, "yyyy-mm-dd hh:mm:ss")
        counts, _ = self.compare(left, left, "prior", ["id"], "decision", ["when"])
        self.assertEqual(counts["matched"], 1)
        prior = (self.root / "prior/summary.json").read_bytes()
        with self.assertRaisesRegex(ValueError, r"field 'when', cell C2.*1900-02-29"):
            self.compare(left, bad, "failed", ["id"], "decision", ["when"])
        self.assertFalse((self.root / "failed").exists())
        self.assertEqual((self.root / "prior/summary.json").read_bytes(), prior)
        counts, _ = self.compare(left, bad, "untracked", ["id"], "decision", [])
        self.assertEqual(counts["all_fields_stable"], 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
