"""Exercise actual SAS binaries and cross-format reconciliation. Install pyreadstat==1.3.2 first."""
import csv
from datetime import datetime, time
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

try:
    import pyreadstat
except ImportError:
    pyreadstat = None

import sas_inputs
from reconcile import reconcile

BASE = Path(__file__).resolve().parent
EXAMPLE = BASE / "example"
FIX = BASE / "fixtures" / "sas"
NATIVE = FIX / "sample.sas7bdat"
V5 = FIX / "sample.xpt"
V8 = EXAMPLE / "baseline.xpt"
FINGERPRINTS = {
    NATIVE: "007425379a0504f5c54a7c0bb8f9776670a2456d3692f37907d38e080ac4b07b",
    V5: "2e7791b96e35234d1f7016b4f4b22ddc93b4c27b7cad6ae23cfc8dab692c79ab",
    FIX / "reference.csv": "33583f3cf4bbdf5749c170fe7b01c26b45dc68368018376df98c15937dbebf72",
    V8: "899a83cb30d01f903a78c1692765796baca301115582829856938723bdde68a1",
    FIX / "padded_key.xpt": "2d01e717879362c0b0ac5d15fea2c9f10295ea11eced20dff543a5e64658af40",
}


def read(path, fields, keys=(), member=None):
    with sas_inputs.open_sas(path, path.suffix[1:], member, set(fields), set(keys)) as (header, rows, info):
        return header, list(rows), info


@unittest.skipUnless(pyreadstat, "SAS checks require pyreadstat==1.3.2")
class SasInputs(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.tmp = Path(temp.name)

    def test_binary_identities(self):
        for path, sha in FINGERPRINTS.items():
            self.assertEqual(hashlib.sha256(path.read_bytes()).hexdigest(), sha, path.name)

    def test_native_and_v5_match_external_reference(self):
        with (FIX / "reference.csv").open(encoding="utf-8-sig", newline="") as source:
            reader = csv.reader(source)
            names = next(reader)
            expected = list(reader)
        for row in expected:
            if row[3]:
                row[3] = datetime.fromisoformat(row[3]).isoformat()
            if row[6]:
                hour, minute, seconds = row[6].split(":")
                row[6] = time.fromisoformat(f"{hour.zfill(2)}:{minute}:{seconds}").isoformat()
        for path in [NATIVE, V5]:
            names_in_file = names if path == NATIVE else [n.upper() for n in names]
            with patch.object(sas_inputs, "READ_ROWS", 3):
                header, rows, info = read(path, names_in_file, member="sample")
            self.assertEqual(header, names_in_file)
            self.assertEqual(rows, list(enumerate(expected, 1)))
            self.assertEqual(info["sha256"], FINGERPRINTS[path])

    def test_native_to_v5_reconciliation(self):
        def column(name):
            return {"name": name, "challenger": name.upper()}
        columns = [column(n) for n in ("mynum", "mydate", "dtime", "myord", "mytime")]
        columns[0]["type"] = "decimal"
        columns[3]["type"] = "decimal"
        config = self.tmp / "config.json"
        config.write_text(json.dumps({"keys": [column("mychar")], "decision": column("mylabl"), "fields": columns}))
        report = reconcile(NATIVE, V5, config, self.tmp / "out", baseline_member="SAMPLE", challenger_member="sample")
        self.assertEqual(report["counts"]["matched"], 5)
        self.assertEqual(report["counts"]["all_fields_stable"], 5)
        self.assertEqual(report["sources"]["challenger"]["xport_version"], 5)

    def test_v8_to_csv_reconciliation(self):
        report = reconcile(V8, EXAMPLE / "challenger.csv", EXAMPLE / "config.json", self.tmp / "out",
                           baseline_member="DECISIONS")
        self.assertEqual(report["counts"],
                         {"matched": 5, "baseline_only": 1, "challenger_only": 1, "decision_changed": 2,
                          "any_field_changed": 3, "terms_only": 1, "all_fields_stable": 2,
                          "baseline_rows": 6, "challenger_rows": 6})
        self.assertEqual(report["sources"]["baseline"]["xport_version"], 8)

    def test_rejected_content_and_selector(self):
        for path in [NATIVE, V5, V8]:
            with self.subTest(path=path), self.assertRaisesRegex(ValueError, "member"):
                read(path, (), member="UNRELATED")
        for name, content in [("fake.xpt", b"apple,banana\n"), ("fake.sas7bdat", b"apple,banana\n"),
                              ("truncated.xpt", V5.read_bytes()[:-1]), ("two.xpt", V5.read_bytes() + V5.read_bytes())]:
            path = self.tmp / name
            path.write_bytes(content)
            with self.subTest(path=name), self.assertRaises(ValueError):
                read(path, ["MYNUM"])

    def test_tagged_missing_collapses_to_null(self):
        data = bytearray(V5.read_bytes())
        start = data.index(b"HEADER RECORD*******OBS     ") + 80
        # External sample stores one character byte followed by six eight-byte numeric fields.
        pos = start + 4 * 49 + 9
        self.assertEqual(data[pos:pos + 8], b".\0\0\0\0\0\0\0")
        data[pos] = ord("A")
        path = self.tmp / "tagged.xpt"
        path.write_bytes(data)
        _, rows, _ = read(path, ["MYDATE"])
        self.assertEqual(rows[4][1][2], "")

    def test_identifier_and_numeric_rendering(self):
        path = FIX / "padded_key.xpt"
        with self.assertRaisesRegex(ValueError, "leading-zero"):
            read(path, ["id", "decision"], ["id"])
        _, rows, _ = read(path, ["id", "decision"], ["decision"])
        self.assertEqual(rows[0][1], ["7", "A"])
        self.assertEqual(sas_inputs._render("0007", True), "0007")
        self.assertEqual(sas_inputs._render(1e-8, False), "0.00000001")
        with self.assertRaisesRegex(ValueError, "exact-integer"):
            sas_inputs._render(float(2**53), True)

    def test_full_and_partial_final_chunks(self):
        # Preserve the genuine V8 descriptor and 44-byte observation layout. Replace just the
        # five-byte character key in each copied observation and restore 80-byte file alignment.
        data = V8.read_bytes()
        start = data.index(b"HEADER RECORD*******OBSV8   ") + 80
        self.assertEqual(data.index(b"A-002") - start, 44)
        template = data[start:start + 44]
        for count in (20000, 20001):
            records = b"".join(f"{i:05d}".encode() + template[5:] for i in range(count))
            path = self.tmp / f"{count}.xpt"
            path.write_bytes(data[:start] + records + b" " * (-len(records) % 80))
            _, rows, _ = read(path, ["application_id"], ["application_id"], "DECISIONS")
            self.assertEqual([(n, values[0]) for n, values in rows],
                             [(i + 1, f"{i:05d}") for i in range(count)])


if __name__ == "__main__":
    if pyreadstat is None:
        raise SystemExit("Install the SAS test dependency with python -m pip install pyreadstat==1.3.2")
    unittest.main(verbosity=2)
