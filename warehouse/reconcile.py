"""Reconcile an entire source snapshot against the offline SQLite warehouse."""

import argparse
import json
import sqlite3
from collections import defaultdict
from contextlib import closing
from pathlib import Path

from warehouse.pipeline import TOKEN, Observation, read_jsonl


def aggregate_counts():
    return {"matched": 0, "missing": 0, "unexpected": 0, "conflicting": 0}


def reconcile(database, expected, source):
    """Compare exact normalized facts from a complete, nonempty source snapshot."""
    if not isinstance(source, str) or not TOKEN.fullmatch(source):
        raise ValueError("source must be a safe identifier token")
    expected_facts = {}
    duplicates = 0
    for obs in expected:
        if obs.source != source:
            raise ValueError("snapshot contains a different source")
        key, value = obs.values()[:3], obs.values()[3:]
        if key in expected_facts:
            if value != expected_facts[key]:
                raise ValueError("conflicting snapshot facts")
            duplicates += 1
        else:
            expected_facts[key] = value
    if not expected_facts:
        raise ValueError("snapshot must contain at least one fact")

    actual = {}
    # URI read-only mode prevents a missing path from creating a new empty warehouse.
    uri = Path(database).resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as conn:
        conn.execute("BEGIN")
        for record in conn.execute(
            "SELECT instrument, timestamp, source, sentiment_score, sentiment_label "
            "FROM sentiment WHERE source = ?",
            (source,),
        ):
            obs = Observation.from_record(
                dict(
                    zip(
                        (
                            "instrument",
                            "timestamp",
                            "source",
                            "sentiment_score",
                            "sentiment_label",
                        ),
                        record,
                        strict=True,
                    )
                )
            )
            if obs.values() != record:
                raise ValueError("warehouse fact is not canonical")
            key = obs.values()[:3]
            if key in actual:
                raise ValueError("duplicate warehouse natural key")
            actual[key] = obs.values()[3:]

    totals = aggregate_counts()
    groups = defaultdict(aggregate_counts)
    for key in sorted(expected_facts.keys() | actual.keys()):
        if key not in actual:
            status = "missing"
        elif key not in expected_facts:
            status = "unexpected"
        elif expected_facts[key] != actual[key]:
            status = "conflicting"
        else:
            status = "matched"
        totals[status] += 1
        groups[(key[0], key[1][:10])][status] += 1
    return {
        "source": source,
        "expected_unique": len(expected_facts),
        "snapshot_duplicates": duplicates,
        "warehouse_unique": len(actual),
        **totals,
        "reconciled": not any(
            totals[k] for k in ("missing", "unexpected", "conflicting")
        ),
        "daily": [
            {"instrument": instrument, "utc_date": date, **counts}
            for (instrument, date), counts in sorted(groups.items())
        ],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--expected", type=Path, required=True, help="complete JSONL snapshot"
    )
    parser.add_argument("--database", type=Path, required=True)
    parser.add_argument("--source", required=True, help="exact source identifier")
    args = parser.parse_args()
    try:
        report = reconcile(args.database, read_jsonl(args.expected), args.source)
    except (ValueError, OSError, sqlite3.Error) as exc:
        parser.exit(1, f"error: {exc}\n")
    print(json.dumps(report, indent=2))
    if not report["reconciled"]:
        parser.exit(2)


if __name__ == "__main__":
    main()
