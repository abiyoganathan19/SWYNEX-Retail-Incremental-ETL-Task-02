
"""
Retail Incremental ETL - SWYNEX Simulated Project

Run:
    py -3.14 -m pip install -r requirements.txt
    py -3.14 incremental_etl.py

The original practice-data.csv is never modified.
"""

from pathlib import Path
import pandas as pd

BASE_DIR = Path(__file__).resolve().parent

SOURCE_FILE = BASE_DIR / "practice-data.csv"
OUTPUT_FILE = BASE_DIR / "working_output.csv"
BATCH_LOG_FILE = BASE_DIR / "etl-run-log.csv"
VALIDATION_FILE = BASE_DIR / "validation-results.csv"

BATCH_DIR = BASE_DIR / "batches"
TEST_DIR = BASE_DIR / "test_inputs"

KEY = "event_id"
TIMESTAMP = "updated_at"

REQUIRED_COLUMNS = [
    "event_id",
    "order_id",
    "updated_at",
    "region",
    "amount",
    "status"
]


# Read CSV files
def read_csv(path):
    return pd.read_csv(
        path,
        dtype={"event_id": "string", "order_id": "string"}
    )


# Validate input data
def validate_input(df, label):

    missing_columns = [
        col for col in REQUIRED_COLUMNS
        if col not in df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"{label}: Missing columns {missing_columns}"
        )

    if df.empty:
        raise ValueError(f"{label}: Input is empty")

    if df[KEY].isna().any():
        raise ValueError(f"{label}: Missing event_id")

    if df[KEY].astype("string").str.strip().eq("").any():
        raise ValueError(f"{label}: Blank event_id")

    if df[KEY].duplicated().any():
        raise ValueError(f"{label}: Duplicate event_id found")

    parsed = pd.to_datetime(
        df[TIMESTAMP],
        utc=True,
        errors="coerce"
    )

    if parsed.isna().any():
        raise ValueError(f"{label}: Invalid timestamp")

    return parsed


# Create batches from the supplied dataset
def prepare_source():

    df = read_csv(SOURCE_FILE)

    validate_input(df, "Source")

    BATCH_DIR.mkdir(exist_ok=True)

    df.iloc[:100].to_csv(
        BATCH_DIR / "batch_01_initial.csv",
        index=False
    )

    df.iloc[100:].to_csv(
        BATCH_DIR / "batch_02_incremental.csv",
        index=False
    )

    return df


# Read existing output
def load_existing():

    if OUTPUT_FILE.exists():
        return read_csv(OUTPUT_FILE)

    return pd.DataFrame(columns=REQUIRED_COLUMNS)


# Incremental ETL processing
def process_batch(batch_path, batch_name, log_rows):

    incoming = read_csv(batch_path)

    incoming_times = validate_input(
        incoming,
        batch_name
    )

    incoming = incoming.copy()
    incoming[TIMESTAMP] = incoming_times

    existing = load_existing()

    if not existing.empty:
        existing[TIMESTAMP] = pd.to_datetime(
            existing[TIMESTAMP],
            utc=True,
            errors="coerce"
        )

    existing_by_id = {
        str(row[KEY]): i
        for i, row in existing.iterrows()
    }

    inserted = 0
    updated = 0
    skipped = 0

    for _, row in incoming.iterrows():

        event_id = str(row[KEY])

        # Insert new record
        if event_id not in existing_by_id:

            existing = pd.concat(
                [existing, pd.DataFrame([row])],
                ignore_index=True
            )

            existing_by_id[event_id] = len(existing) - 1
            inserted += 1

        # Update existing record only if timestamp is newer
        else:

            idx = existing_by_id[event_id]

            old_time = pd.to_datetime(
                existing.at[idx, TIMESTAMP],
                utc=True,
                errors="coerce"
            )

            new_time = pd.to_datetime(
                row[TIMESTAMP],
                utc=True,
                errors="coerce"
            )

            if pd.isna(old_time) or new_time > old_time:

                for col in REQUIRED_COLUMNS:
                    existing.at[idx, col] = row[col]

                updated += 1

            else:
                skipped += 1

    existing = existing[REQUIRED_COLUMNS].copy()

    existing[TIMESTAMP] = pd.to_datetime(
        existing[TIMESTAMP],
        utc=True
    ).map(
        lambda x: x.strftime("%Y-%m-%dT%H:%M:%SZ")
    )

    existing = existing.sort_values(
        KEY
    ).reset_index(drop=True)

    existing.to_csv(
        OUTPUT_FILE,
        index=False
    )

    log_rows.append({
        "batch": batch_name,
        "input_records": len(incoming),
        "inserted_records": inserted,
        "updated_records": updated,
        "skipped_records": skipped,
        "output_total_records": len(existing),
        "result": "PASS"
    })

    return existing, inserted, updated, skipped


# Main program
def main():

    # RESET PREVIOUS OUTPUT FOR A FRESH TEST RUN
    if OUTPUT_FILE.exists():
        OUTPUT_FILE.unlink()

    if BATCH_LOG_FILE.exists():
        BATCH_LOG_FILE.unlink()

    if VALIDATION_FILE.exists():
        VALIDATION_FILE.unlink()

    if not SOURCE_FILE.exists():
        raise FileNotFoundError(
            "Place practice-data.csv in this project folder."
        )

    original = prepare_source()

    log_rows = []
    validations = []

    # T01: Initial load - first 100 records
    output, inserted, updated, skipped = process_batch(
        BATCH_DIR / "batch_01_initial.csv",
        "Initial load",
        log_rows
    )

    validations.append({
        "test_id": "T01",
        "test_case": "Initial load",
        "expected": "100 records inserted",
        "observed": f"{inserted} inserted; {len(output)} total",
        "pass_fail": (
            "PASS"
            if inserted == 100 and len(output) == 100
            else "FAIL"
        ),
        "evidence": "working_output.csv; etl-run-log.csv"
    })

    # T02: Incremental load - remaining 60 records
    output, inserted, updated, skipped = process_batch(
        BATCH_DIR / "batch_02_incremental.csv",
        "Incremental load",
        log_rows
    )

    validations.append({
        "test_id": "T02",
        "test_case": "Incremental new-record load",
        "expected": "60 new records; total 160",
        "observed": f"{inserted} inserted; {len(output)} total",
        "pass_fail": (
            "PASS"
            if inserted == 60 and len(output) == 160
            else "FAIL"
        ),
        "evidence": "working_output.csv; etl-run-log.csv"
    })

    # T03: Replay the same batch
    output, inserted, updated, skipped = process_batch(
        BATCH_DIR / "batch_02_incremental.csv",
        "Replay same batch",
        log_rows
    )

    duplicate_count = output[KEY].duplicated().sum()

    validations.append({
        "test_id": "T03",
        "test_case": "Replay same batch",
        "expected": "0 inserted; 0 updated; no duplicates",
        "observed": (
            f"{inserted} inserted; {updated} updated; "
            f"{skipped} skipped; duplicates={duplicate_count}"
        ),
        "pass_fail": (
            "PASS"
            if inserted == 0
            and updated == 0
            and duplicate_count == 0
            else "FAIL"
        ),
        "evidence": "working_output.csv; etl-run-log.csv"
    })

    # T04: Create a test-only updated record
    TEST_DIR.mkdir(exist_ok=True)

    test_update = original.iloc[[0]].copy()

    test_update["amount"] = (
        test_update["amount"].astype(int) + 10
    )

    old_ts = pd.to_datetime(
        test_update[TIMESTAMP],
        utc=True
    )

    test_update[TIMESTAMP] = (
        old_ts + pd.Timedelta(days=1)
    ).dt.strftime("%Y-%m-%dT%H:%M:%SZ")

    update_path = (
        TEST_DIR / "test_only_updated_record.csv"
    )

    test_update.to_csv(
        update_path,
        index=False
    )

    output_before_update = len(output)

    output, inserted, updated, skipped = process_batch(
        update_path,
        "Test-only updated record",
        log_rows
    )

    validations.append({
        "test_id": "T04",
        "test_case": "Update existing event",
        "expected": "0 inserted; 1 updated; total remains 160",
        "observed": (
            f"{inserted} inserted; {updated} updated; "
            f"total={len(output)}"
        ),
        "pass_fail": (
            "PASS"
            if inserted == 0
            and updated == 1
            and len(output) == output_before_update
            else "FAIL"
        ),
        "evidence": (
            "test_inputs/test_only_updated_record.csv; "
            "working_output.csv"
        )
    })

    # T05: Empty input validation
    try:

        validate_input(
            pd.DataFrame(columns=REQUIRED_COLUMNS),
            "Empty-input test"
        )

        empty_observed = "Unexpectedly accepted"
        empty_pass = "FAIL"

    except ValueError as exc:

        empty_observed = str(exc)

        empty_pass = (
            "PASS"
            if "empty" in str(exc).lower()
            else "FAIL"
        )

    validations.append({
        "test_id": "T05",
        "test_case": "Empty input",
        "expected": "Reject empty input",
        "observed": empty_observed,
        "pass_fail": empty_pass,
        "evidence": "incremental_etl.py"
    })

    # Save logs and validation results
    pd.DataFrame(log_rows).to_csv(
        BATCH_LOG_FILE,
        index=False
    )

    pd.DataFrame(validations).to_csv(
        VALIDATION_FILE,
        index=False
    )

    # Final summary
    final = read_csv(OUTPUT_FILE)

    final_times = pd.to_datetime(
        final[TIMESTAMP],
        utc=True,
        errors="coerce"
    )

    passed = sum(
        item["pass_fail"] == "PASS"
        for item in validations
    )

    print("\n=== RETAIL INCREMENTAL ETL SUMMARY ===")
    print(f"Original source records : {len(original)}")
    print(f"Final output records    : {len(final)}")
    print(f"Unique event IDs        : {final[KEY].nunique()}")
    print(f"Duplicate event IDs     : {final[KEY].duplicated().sum()}")
    print(f"Invalid timestamps      : {final_times.isna().sum()}")
    print(f"Validation tests passed : {passed}/{len(validations)}")

    print(f"Output file             : {OUTPUT_FILE.name}")
    print(f"Run log                 : {BATCH_LOG_FILE.name}")
    print(f"Validation file         : {VALIDATION_FILE.name}")

    print("\nOriginal practice-data.csv remains unchanged.")

    if passed != len(validations):
        raise SystemExit(
            "One or more validation tests failed. "
            "Review validation-results.csv."
        )


if __name__ == "__main__":
    main()
