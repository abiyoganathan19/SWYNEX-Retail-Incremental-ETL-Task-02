# Retail Incremental ETL Pipeline – Task 02

## Project Overview
This project demonstrates an Incremental Extract, Transform, Load (ETL) pipeline using Python and Pandas for a simulated retail dataset.

The pipeline processes data in batches, identifies new records, handles duplicate records, updates existing records based on timestamps, and validates the final output.

## Objectives
- Build an incremental ETL workflow.
- Process initial and incremental data batches.
- Identify and avoid duplicate records.
- Update records using the `updated_at` timestamp.
- Validate the processed output.
- Document assumptions and limitations.

## Technologies Used
- Python 3.14
- Pandas
- CSV files
- Visual Studio Code

## Project Structure
```text
retail_incremental_etl_project/
│
├── batches/
│   ├── batch_01_initial.csv
│   └── batch_02_incremental.csv
│
├── test_inputs/
│   └── test_only_updated_record.csv
│
├── incremental_etl.py
├── practice-data.csv
├── data-dictionary.csv
├── validation-template.csv
├── working_output.csv
├── etl-run-log.csv
├── validation-results.csv
├── execution-output.txt
├── assumptions.md
├── requirements.txt
├── .gitignore
└── README.md
```

## ETL Workflow
1. Read the supplied retail source dataset.
2. Split the source records into initial and incremental batches.
3. Load the initial batch into the output file.
4. Process the incremental batch and insert new records.
5. Replay the same batch to test duplicate handling.
6. Test an updated record using a newer timestamp.
7. Validate the final output and generate execution logs.

## Execution

### 1. Install dependencies
```bash
py -3.14 -m pip install -r requirements.txt
```

### 2. Run the ETL pipeline
```bash
py -3.14 incremental_etl.py
```

## Validation Results

**Validation Summary: 5/5 Tests Passed**

| Metric | Result |
|---|---:|
| Original source records | 160 |
| Final output records | 160 |
| Unique event IDs | 160 |
| Duplicate event IDs | 0 |
| Invalid timestamps | 0 |
| Validation tests passed | 5/5 |

## Deliverables
- `working_output.csv` – Final processed data.
- `etl-run-log.csv` – ETL execution log.
- `validation-results.csv` – Validation test results.
- `execution-output.txt` – Execution summary.
- `assumptions.md` – Project assumptions and limitations.

## Assumptions and Limitations
- `event_id` is treated as the unique record identifier.
- `updated_at` is used to identify newer records.
- The supplied dataset contains 160 unique event IDs.
- A clearly labelled test-only record is used to demonstrate update handling.
- The pipeline is a local file-based demonstration and resets generated outputs at the beginning of each execution.
- It does not include production database integration, scheduling, or concurrency management.

## Data Source
The project uses the supplied simulated retail practice dataset and its data dictionary for educational purposes.

## Conclusion
## author
**ABINAYA SRI Y S**
This project demonstrates the fundamental concepts of incremental ETL processing, batch loading, duplicate handling, timestamp-based updates, and data validation using Python and Pandas.
