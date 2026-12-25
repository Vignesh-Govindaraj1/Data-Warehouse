import json
from pathlib import Path
import tempfile
import unittest

from warehouse.pipeline import (
    Observation, daily_report, load_batch, read_jsonl, synthetic_records,
)


class PipelineTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.database = Path(self.temp.name) / "warehouse.sqlite"
        self.path = Path(self.temp.name) / "input.jsonl"
        self.records = list(synthetic_records(days=2))

    def write(self, records):
        self.path.write_text("".join(json.dumps(r) + "\n" for r in records), encoding="utf-8")

    def load(self, records):
        self.write(records)
        return load_batch(self.database, read_jsonl(self.path))

    def test_synthetic_fixture(self):
        self.assertEqual(self.records, list(synthetic_records(days=2)))
        self.assertEqual(len(self.records), 12)
        for record in self.records:
            Observation.from_record(record)

    def test_idempotent_load_and_aggregate(self):
        self.assertEqual(self.load(self.records), {"inserted": 12, "duplicates": 0, "total": 12})
        self.assertEqual(self.load(self.records), {"inserted": 0, "duplicates": 12, "total": 12})
        rows = daily_report(self.database)
        self.assertEqual(len(rows), 4)
        for row in rows:
            self.assertEqual(row["observations"], 3)
            self.assertEqual(row["positive"] + row["neutral"] + row["negative"], 3)
            scores = [r["sentiment_score"] for r in self.records
                      if r["instrument"] == row["instrument"] and r["timestamp"][:10] == row["utc_date"]]
            self.assertAlmostEqual(row["mean_score"], sum(scores) / len(scores), places=6)

    def test_timezone_normalizes_duplicate(self):
        record = self.records[0]
        self.load([record])
        same = dict(record, timestamp="2024-01-01T09:00:00+01:00")
        self.assertEqual(self.load([same]), {"inserted": 0, "duplicates": 1, "total": 1})

    def test_invalid_records_roll_back(self):
        self.load([self.records[0]])
        invalid = dict(self.records[2], sentiment_score=2)
        with self.assertRaisesRegex(ValueError, "line 2"):
            self.load([self.records[1], invalid])
        self.assertEqual(sum(r["observations"] for r in daily_report(self.database)), 1)

    def test_conflict_rolls_back(self):
        self.load([self.records[0]])
        existing = self.records[0]
        score = -1 if existing["sentiment_score"] != -1 else 1
        conflict = dict(existing, sentiment_score=score,
                        sentiment_label="negative" if score < 0 else "positive")
        with self.assertRaisesRegex(ValueError, "conflicting"):
            self.load([self.records[1], conflict])
        self.assertEqual(sum(r["observations"] for r in daily_report(self.database)), 1)

    def test_provenance_kept_separate(self):
        record = self.records[0]
        another = dict(record, source="synthetic_v2")
        self.assertEqual(self.load([record, another])["total"], 2)
        self.assertEqual(len(daily_report(self.database)), 2)

    def test_validation_contract(self):
        for change in (
            {"sentiment_score": True}, {"sentiment_score": float("nan")},
            {"sentiment_score": float("inf")}, {"sentiment_score": 0, "sentiment_label": "positive"},
            {"timestamp": "2024-01-01T08:00:00"}, {"timestamp": "2024-13-01T08:00:00Z"},
            {"source": ""}, {"instrument": "bad identifier"}, {"extra": "unexpected"},
        ):
            with self.subTest(change=change), self.assertRaises(ValueError):
                Observation.from_record(dict(self.records[0], **change))

    def test_invalid_json_rolls_back(self):
        self.load([self.records[0]])
        self.path.write_text(json.dumps(self.records[1]) + "\nnot-json\n", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "line 2"):
            load_batch(self.database, read_jsonl(self.path))
        self.assertEqual(sum(r["observations"] for r in daily_report(self.database)), 1)


if __name__ == "__main__":
    unittest.main()
