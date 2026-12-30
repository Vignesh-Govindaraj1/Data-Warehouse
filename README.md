# Data Warehouse — market sentiment ingestion and analytics

An academic data-warehouse repository containing a historical sentiment ingestion sketch and Tableau visualization workbook. The original academic files are retained; their data, external services and results have not been independently reproduced. Individual or group contributions to the original coursework have not been verified.

## Reproducible offline pipeline

The AI-assisted maintenance extension implements a local, dependency-free JSON Lines → SQLite sentiment warehouse. It uses synthetic observations; no investment data provider, cloud account, Tableau installation or network connection is required. Python 3.12 is the tested runtime.

From the repository root:

```bash
python -m venv .venv
# Linux/macOS:
source .venv/bin/activate
# Windows PowerShell: .venv\Scripts\Activate.ps1

python -m unittest discover -s tests -v
mkdir output
python -m warehouse.pipeline generate --output output/sentiment.jsonl
python -m warehouse.pipeline load --input output/sentiment.jsonl --database output/warehouse.sqlite
python -m warehouse.pipeline load --input output/sentiment.jsonl --database output/warehouse.sqlite
python -m warehouse.pipeline report --database output/warehouse.sqlite
```

The generator refuses to overwrite an existing output file; use a new filename to generate another fixture. The second load should insert zero rows. The CLI reports inserted, duplicate and total row counts.

### Data model and quality contract

Each line contains exactly five fields:

| Field | Contract |
| --- | --- |
| instrument | Identifier, e.g. DEMO_INDEX_A |
| timestamp | ISO 8601 timestamp with timezone, normalized to UTC |
| source | Provenance identifier, e.g. synthetic_v1 |
| sentiment_score | Finite numeric value between -1 and 1 |
| sentiment_label | Negative below -0.2, positive above 0.2, neutral otherwise (lowercase) |

The natural key is (instrument, timestamp, source). Identical retries are ignored; conflicting facts and invalid records roll back the entire batch. The daily report groups by UTC date, instrument and source and reports sample counts, mean scores and label counts. The fixture creates two fictitious indices, three observations per day for seven days, using a fixed seed; it is not real market sentiment and includes weekends. No claims are made about prediction or financial performance.

Default fixture verified locally: 42 records inserted, 42 exact duplicates skipped on replay, 42 total stored, 14 daily groups. Eight regression tests cover data validation, UTC normalization, idempotency, provenance, aggregation and transaction rollback. The SQLite schema is an educational example; the original Tableau workbook neither reads nor validates this schema.

## Reconcile a complete source snapshot

After loading the fixture, run the read-only quality check:

```bash
python -m warehouse.reconcile --expected output/sentiment.jsonl --database output/warehouse.sqlite --source synthetic_v1
```

The check compares exact normalized facts in the complete source snapshot with
all stored facts for that source. It reports matched, missing, unexpected and
conflicting keys, overall and by UTC date/instrument. Equal totals alone are
not proof of reconciliation. Exact duplicate input facts are counted once;
conflicting input facts, duplicate JSON object fields, invalid records, empty
snapshots and mixed sources are rejected. Other warehouse sources are excluded.
Exit status is 0 for an exact match, 2 for discrepancies (JSON still emitted),
and 1 for invalid input or database errors. The database is opened read-only;
no rows or historical artifacts are modified.

This is a full-snapshot contract, not an incremental feed or a verification of
source licensing or authenticity. Use only a source for which the entire
expected snapshot is known and authorized. It is an in-memory educational
check for bounded datasets, not a production-scale reconciliation engine.

## Original academic artifacts

- `Investing_scrap.py`: historical sketch of external sentiment ingestion to Google Cloud Storage. Do not execute it as-is: it starts a scheduler on import, assumes a JSON response, lacks a datetime import and expects external configuration. The offline pipeline replaces none of its historical results.
- `Datawarehouse_Visualization.twb` and recovery workbooks: original Tableau artifacts, preserved byte-for-byte. The workbook references an external PostgreSQL data source; its schema, underlying data, access rights and output have not been reproduced.
- The previously tracked Windows virtual environment (`Lib/`, `Scripts/`, `pyvenv.cfg`) is removed from the current tree. Git history is unchanged; recreate local environments instead of committing them. New generated databases and outputs are ignored.

Before any real-data extension, establish source licensing, define an adapter contract, review workbook and configuration metadata for sensitivity, and validate data quality against an authorized source. No external scraping, cloud uploads or credentials are required by the new workflow.
