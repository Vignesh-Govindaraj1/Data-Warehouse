import json
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from warehouse.pipeline import Observation, load_batch, read_jsonl, synthetic_records
from warehouse.reconcile import reconcile


class ReconcileTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.database = Path(self.temp.name) / "warehouse.sqlite"
        self.path = Path(self.temp.name) / "expected.jsonl"
        self.records = list(synthetic_records(days=2))

    def write(self, records):
        self.path.write_text(
            "".join(json.dumps(r) + "\n" for r in records), encoding="utf-8"
        )

    def load(self, records):
        return load_batch(self.database, map(Observation.from_record, records))

    def compare(self, records):
        self.write(records)
        return reconcile(self.database, read_jsonl(self.path), "synthetic_v1")

    def test_exact_snapshot_retry_and_source_isolation(self):
        other = dict(self.records[0], source="other")
        self.load(self.records + [other])
        before = self.database.read_bytes()
        same = dict(self.records[0], timestamp="2024-01-01T09:00:00+01:00")
        result = self.compare(self.records + [same])
        self.assertTrue(result["reconciled"])
        self.assertEqual(result["expected_unique"], 12)
        self.assertEqual(result["warehouse_unique"], 12)
        self.assertEqual(result["snapshot_duplicates"], 1)
        self.assertEqual(result["matched"], 12)
        self.assertEqual(len(result["daily"]), 4)
        self.assertEqual(self.database.read_bytes(), before)

    def test_all_discrepancy_types_even_when_totals_match(self):
        conflicting = dict(
            self.records[1], sentiment_score=1, sentiment_label="positive"
        )
        extra = dict(self.records[0], timestamp="2024-01-03T08:00:00+00:00")
        self.load([conflicting, *self.records[2:], extra])
        result = self.compare(self.records)
        self.assertFalse(result["reconciled"])
        self.assertEqual(result["expected_unique"], result["warehouse_unique"])
        self.assertEqual(
            (
                result["matched"],
                result["missing"],
                result["unexpected"],
                result["conflicting"],
            ),
            (10, 1, 1, 1),
        )
        self.assertEqual(sum(r["unexpected"] for r in result["daily"]), 1)
        self.assertEqual(sum(r["missing"] for r in result["daily"]), 1)

    def test_missing_database_does_not_create(self):
        self.write(self.records)
        with self.assertRaises(sqlite3.Error):
            reconcile(self.database, read_jsonl(self.path), "synthetic_v1")
        self.assertFalse(self.database.exists())

    def test_reject_empty_mixed_or_conflicting_snapshot(self):
        self.load(self.records)
        conflicting = dict(
            self.records[0], sentiment_score=-1, sentiment_label="negative"
        )
        for sample in (
            [],
            [dict(self.records[0], source="other")],
            [self.records[0], conflicting],
        ):
            with self.subTest(sample=sample), self.assertRaises(ValueError):
                self.compare(sample)

    def test_invalid_warehouse_fact_rejected(self):
        self.load(self.records)
        with sqlite3.connect(self.database) as conn:
            conn.execute(
                "UPDATE sentiment SET sentiment_label='neutral' WHERE sentiment_score > 0.2"
            )
        with self.assertRaises(ValueError):
            self.compare(self.records)

    def test_duplicate_json_field_rejected_and_load_rolls_back(self):
        self.load(self.records[:1])
        valid = json.dumps(self.records[1])
        duplicate = json.dumps(self.records[2])[:-1] + ', "source": "synthetic_v1"}'
        self.path.write_text(valid + "\n" + duplicate + "\n", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "line 2: duplicate JSON field"):
            load_batch(self.database, read_jsonl(self.path))
        self.assertEqual(self.compare(self.records[:1])["matched"], 1)
        self.assertTrue(self.compare(self.records[:1])["reconciled"])

    def test_cli_exit_codes(self):
        self.load(self.records)
        self.write(self.records)
        command = [
            sys.executable,
            "-m",
            "warehouse.reconcile",
            "--expected",
            str(self.path),
            "--database",
            str(self.database),
            "--source",
            "synthetic_v1",
        ]
        exact = subprocess.run(command, capture_output=True, text=True, check=False)
        self.assertEqual(exact.returncode, 0)
        self.assertTrue(json.loads(exact.stdout)["reconciled"])
        self.write(self.records[1:])
        discrepancy = subprocess.run(
            command, capture_output=True, text=True, check=False
        )
        self.assertEqual(discrepancy.returncode, 2)
        self.assertEqual(json.loads(discrepancy.stdout)["unexpected"], 1)
        self.path.write_text("not-json", encoding="utf-8")
        invalid = subprocess.run(command, capture_output=True, text=True, check=False)
        self.assertEqual(invalid.returncode, 1)


if __name__ == "__main__":
    unittest.main()
