# Mini Airflow Data Pipeline

A beginner Airflow DAG built as part of a data engineering learning curriculum.

## Pipeline Overview

generate_data → process_data → save_data → notify_completion

## What Each Task Does

| Task | Description |
|---|---|
| `generate_data` | Generates numbers 1–10 and passes them via XCom |
| `process_data` | Squares each number (e.g. 3 → 9) |
| `save_data` | Writes squared numbers to `/tmp/processed_data.txt` |
| `notify_completion` | Prints a success message |

## Tools Used
- Apache Airflow 3
- Python 3
- PythonOperator
- XCom for inter-task data passing

## How to Run
1. Place `mini_pipeline.py` in your Airflow `dags/` folder
2. Open Airflow UI at `http://localhost:8080`
3. Search for `mini_data_pipeline` and trigger manually
