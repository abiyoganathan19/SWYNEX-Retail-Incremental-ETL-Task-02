# Retail Incremental ETL (Simulated) – SWYNEX Task

## Project objective
Build a repeatable incremental ETL demonstration using the supplied retail practice dataset. The pipeline inserts new `event_id` records and updates an existing record only when the incoming `updated_at` timestamp is newer than the stored timestamp.

## Input data
- `practice-data.csv` – supplied simulated retail data (160 rows, 6 columns).
- `data-dictionary.csv` – supplied field descriptions.
- `validation-template.csv` – supplied validation template.

The original practice data is copied into this project and is not modified by the pipeline.

## Technology
- Python
- Pandas
- CSV files
- Visual Studio Code

## Setup
Open this folder in VS Code. In the terminal run:

```bash
py -3.14 -m pip install -r requirements.txt
py -3.14 incremental_etl.py
```

If your Python launcher uses another installed version, replace `-3.14` with that version.

## Pipeline steps
1. Read the supplied source CSV, keeping identifiers as text.
2. Validate required columns, non-empty input, unique `event_id`, and valid timestamps.
3. Split the same supplied source into a reproducible initial batch (first 100 rows) and incremental batch (remaining 60 rows).
4. Load the initial batch into `working_output.csv`.
5. Process the second batch, inserting only event IDs not already present.
6. Replay the second batch to demonstrate idempotency: no duplicates are inserted.
7. Process a clearly labelled test-only newer version of an existing event to demonstrate an update based on `updated_at`.
8. Save run logs and validation results.

## Expected generated files
- `working_output.csv` – final current-state output.
- `etl-run-log.csv` – records processed, inserted, updated, skipped and output total per run.
- `validation-results.csv` – expected vs observed results for five validation tests.
- `batches/` – reproducible input batches.
- `test_inputs/test_only_updated_record.csv` – test-only modified copy used to demonstrate an update.

## Validation cases
- T01: initial load inserts 100 records.
- T02: incremental batch inserts the remaining 60 records.
- T03: replaying the same batch inserts no duplicates.
- T04: a newer version of an existing event updates that event without increasing row count.
- T05: empty input is rejected with a clear message.

## Assumptions and decisions
See `assumptions.md`.

## Limitations
This is a local, file-based learning demonstration, not a production ETL service. The supplied dataset contains one version per event and no genuine change history. Therefore, the update demonstration uses a clearly labelled test-only modified copy derived from one supplied row. The pipeline uses `event_id` as the business key and `updated_at` as the change-order field, based on the supplied field names and task context; confirm these choices with a real data owner before production use. There is no database, scheduler, transaction management, source watermark service, or concurrent-run protection.

## Data safety
The project uses only the supplied simulated practice data and a test-only copy derived from it. Do not add real customer data, passwords, API keys, or confidential information.
