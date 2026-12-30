"""Validate and load sentiment observations into a local SQLite warehouse."""
import argparse
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import json
import math
from pathlib import Path
import random
import re
import sqlite3

SCHEMA = """
CREATE TABLE IF NOT EXISTS sentiment (
    instrument TEXT NOT NULL,
    timestamp TEXT NOT NULL,
    source TEXT NOT NULL,
    sentiment_score REAL NOT NULL CHECK (sentiment_score BETWEEN -1 AND 1),
    sentiment_label TEXT NOT NULL CHECK (sentiment_label IN ('negative', 'neutral', 'positive')),
    PRIMARY KEY (instrument, timestamp, source)
);
"""
FIELDS = {"instrument", "timestamp", "source", "sentiment_score", "sentiment_label"}
TOKEN = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}")


def label_for_score(score):
    if score > 0.2:
        return "positive"
    if score < -0.2:
        return "negative"
    return "neutral"


@dataclass(frozen=True)
class Observation:
    instrument: str
    timestamp: str
    source: str
    sentiment_score: float
    sentiment_label: str

    @classmethod
    def from_record(cls, record):
        if not isinstance(record, dict) or set(record) != FIELDS:
            raise ValueError("record must contain exactly the five expected fields")
        instrument, source = record["instrument"], record["source"]
        for field in (instrument, source):
            if not isinstance(field, str) or not TOKEN.fullmatch(field):
                raise ValueError("instrument and source must be safe identifier tokens")
        timestamp = record["timestamp"]
        if not isinstance(timestamp, str) or "T" not in timestamp:
            raise ValueError("timestamp must be ISO 8601 with a time zone")
        try:
            observed = datetime.fromisoformat(timestamp)
            if observed.tzinfo is None or observed.utcoffset() is None:
                raise ValueError("timestamp must include a time zone")
            normalized = observed.astimezone(timezone.utc).isoformat()
        except (ValueError, OverflowError) as exc:
            raise ValueError("invalid or timezone-naive timestamp") from exc
        score = record["sentiment_score"]
        if isinstance(score, bool) or not isinstance(score, (int, float)):
            raise ValueError("sentiment score must be numeric")
        if not -1 <= score <= 1 or not math.isfinite(score):
            raise ValueError("sentiment score must be finite and in [-1, 1]")
        label = record["sentiment_label"]
        if label != label_for_score(score):
            raise ValueError("sentiment label does not match score threshold")
        return cls(instrument, normalized, source, float(score), label)

    def values(self):
        return (self.instrument, self.timestamp, self.source,
                self.sentiment_score, self.sentiment_label)


def synthetic_records(days=7, seed=42):
    """Fictitious values, not exchange or news-provider observations."""
    if days < 1:
        raise ValueError("days must be positive")
    rng = random.Random(seed)
    start = datetime(2024, 1, 1, tzinfo=timezone.utc)
    for day in range(days):
        for hour in (8, 12, 16):
            for instrument in ("DEMO_INDEX_A", "DEMO_INDEX_B"):
                score = round(rng.uniform(-1, 1), 4)
                yield {
                    "instrument": instrument,
                    "timestamp": (start + timedelta(days=day, hours=hour)).isoformat(),
                    "source": "synthetic_v1",
                    "sentiment_score": score,
                    "sentiment_label": label_for_score(score),
                }


def unique_fields(pairs):
    record = {}
    for key, value in pairs:
        if key in record:
            raise ValueError("duplicate JSON field")
        record[key] = value
    return record


def read_jsonl(path):
    with Path(path).open(encoding="utf-8") as handle:
        for line_no, line in enumerate(handle, 1):
            try:
                yield Observation.from_record(json.loads(line, object_pairs_hook=unique_fields))
            except (ValueError, TypeError) as exc:
                raise ValueError(f"line {line_no}: {exc}") from exc


def load_batch(database, observations):
    """One transaction: exact retries are skipped; conflicting facts roll back."""
    inserted = duplicates = 0
    with closing(sqlite3.connect(database)) as conn, conn:
        conn.execute(SCHEMA)
        conn.execute("BEGIN IMMEDIATE")
        for observation in observations:
            values = observation.values()
            existing = conn.execute(
                "SELECT sentiment_score, sentiment_label FROM sentiment "
                "WHERE instrument = ? AND timestamp = ? AND source = ?",
                values[:3],
            ).fetchone()
            if existing is None:
                conn.execute("INSERT INTO sentiment VALUES (?, ?, ?, ?, ?)", values)
                inserted += 1
            elif existing == values[3:]:
                duplicates += 1
            else:
                raise ValueError("conflicting observation for existing instrument/time/source")
        total = conn.execute("SELECT COUNT(*) FROM sentiment").fetchone()[0]
    return {"inserted": inserted, "duplicates": duplicates, "total": total}


def daily_report(database):
    """Aggregate by UTC date, instrument and source (never mix provenance)."""
    with closing(sqlite3.connect(database)) as conn, conn:
        conn.row_factory = sqlite3.Row
        return [dict(row) for row in conn.execute("""
            SELECT instrument, source, substr(timestamp, 1, 10) AS utc_date,
                   COUNT(*) AS observations, ROUND(AVG(sentiment_score), 6) AS mean_score,
                   SUM(sentiment_label = 'positive') AS positive,
                   SUM(sentiment_label = 'neutral') AS neutral,
                   SUM(sentiment_label = 'negative') AS negative
            FROM sentiment
            GROUP BY instrument, source, utc_date
            ORDER BY instrument, source, utc_date
        """)]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    generate = commands.add_parser("generate", help="write synthetic JSONL")
    generate.add_argument("--output", type=Path, required=True)
    generate.add_argument("--days", type=int, default=7)
    generate.add_argument("--seed", type=int, default=42)
    load = commands.add_parser("load", help="validate and transactionally load JSONL")
    load.add_argument("--input", type=Path, required=True)
    load.add_argument("--database", type=Path, required=True)
    report = commands.add_parser("report", help="print daily warehouse aggregates")
    report.add_argument("--database", type=Path, required=True)
    args = parser.parse_args()
    try:
        if args.command == "generate":
            # Validate before opening to avoid truncating an existing file on bad days.
            if args.days < 1:
                raise ValueError("days must be positive")
            with args.output.open("x", encoding="utf-8") as handle:
                for record in synthetic_records(args.days, args.seed):
                    handle.write(json.dumps(record) + "\n")
        elif args.command == "load":
            print(json.dumps(load_batch(args.database, read_jsonl(args.input))))
        else:
            if not args.database.is_file():
                raise ValueError("database does not exist")
            print(json.dumps(daily_report(args.database), indent=2))
    except (ValueError, OSError, sqlite3.Error) as exc:
        parser.exit(1, f"error: {exc}\n")


if __name__ == "__main__":
    main()
