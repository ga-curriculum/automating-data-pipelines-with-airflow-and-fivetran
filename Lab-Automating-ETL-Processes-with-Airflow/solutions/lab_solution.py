"""
lab_solution.py — Module 10: Automating Data Pipelines with Airflow and Fivetran
Lab: Automating ETL Processes with Airflow — COMPLETE SOLUTION

This file contains fully implemented versions of all 8 task functions.
It is intended for instructor use only — do not distribute to learners before the lab.

Assumes a CSV file at DATA_PATH with at least these columns:
  - order_date (string or datetime)
  - region (string)
  - category (string)
  - revenue (numeric)
  - status (string)

If you don't have a file from Module 9, generate a sample with the block at the bottom.
"""

import json
import logging
import os
from datetime import datetime, timedelta

import pandas as pd

from airflow import DAG
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.utils.trigger_rule import TriggerRule

# ── Logging ────────────────────────────────────────────────────────────────────
log = logging.getLogger(__name__)

# ── Configuration ──────────────────────────────────────────────────────────────
DATA_PATH   = "/tmp/raw_sales.csv"    # update to your actual CSV path
DATE_COLUMN = "order_date"
AUDIT_DIR   = "/tmp"


# ── Callbacks ──────────────────────────────────────────────────────────────────

def send_failure_notification(context):
    """
    Fires when a task fails after exhausting all retries.
    Replace the log statement with a real Slack or PagerDuty call in production.
    """
    import requests  # only needed if making an HTTP call

    task_instance = context.get("task_instance")
    dag_id  = context.get("dag").dag_id
    task_id = task_instance.task_id
    exec_date = context.get("execution_date")
    log_url = task_instance.log_url

    # Structured failure log — in production, post to Slack webhook
    log.error(
        "PIPELINE FAILURE | DAG: %s | Task: %s | Execution Date: %s | Logs: %s",
        dag_id, task_id, exec_date, log_url,
    )

    # Example Slack notification (uncomment and set SLACK_WEBHOOK_URL to use)
    # SLACK_WEBHOOK_URL = os.environ.get("SLACK_WEBHOOK_URL", "")
    # if SLACK_WEBHOOK_URL:
    #     message = {
    #         "text": (
    #             f":red_circle: *Pipeline Failure*\n"
    #             f"*DAG:* `{dag_id}`\n"
    #             f"*Task:* `{task_id}`\n"
    #             f"*Execution Date:* `{exec_date}`\n"
    #             f"*Logs:* <{log_url}|View Logs>"
    #         )
    #     }
    #     requests.post(SLACK_WEBHOOK_URL, json=message, timeout=10)


def handle_sla_miss(dag, task_list, blocking_task_list, slas, blocking_tis):
    """
    Fires when any task in the DAG exceeds its configured SLA.
    Airflow fires this callback but does NOT stop the task.
    """
    log.warning(
        "SLA MISS | DAG: %s | Blocking tasks: %s | SLAs missed: %s",
        dag.dag_id,
        [t.task_id for t in blocking_task_list],
        [str(s) for s in slas],
    )


# ── Default arguments ──────────────────────────────────────────────────────────

default_args = {
    "owner": "data-team",
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": True,
    "email": ["data-alerts@company.com"],
    "on_failure_callback": send_failure_notification,
}


# ── DAG definition ─────────────────────────────────────────────────────────────

with DAG(
    dag_id="module10_automating_etl_solution",
    default_args=default_args,
    description="Module 10 — complete solution DAG with retries, branching, and audit logging",
    schedule_interval="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    sla_miss_callback=handle_sla_miss,
    tags=["module-10", "solution"],
) as dag:

    # ── Task 1: check_data_freshness ───────────────────────────────────────────
    def check_data_freshness(**context):
        """
        Read the source CSV, find the max date in DATE_COLUMN, compare to yesterday.
        Returns "fresh" if the data is recent, "stale" if it is more than 1 day old.
        Pushes the result and the max_date to XCom.
        """
        if not os.path.exists(DATA_PATH):
            # Generate a sample file for demonstration if no real file exists
            _generate_sample_csv(DATA_PATH)
            log.info("Generated sample data at %s", DATA_PATH)

        df = pd.read_csv(DATA_PATH)
        df[DATE_COLUMN] = pd.to_datetime(df[DATE_COLUMN], errors="coerce")

        # Drop rows where the date could not be parsed
        df = df.dropna(subset=[DATE_COLUMN])
        max_date = df[DATE_COLUMN].max()

        yesterday = datetime.today() - timedelta(days=1)
        result = "fresh" if max_date >= yesterday.replace(hour=0, minute=0, second=0, microsecond=0) else "stale"

        log.info("Max date in source data: %s | Freshness status: %s", max_date, result)

        # Push both the freshness result and the max_date for use in downstream tasks
        context["ti"].xcom_push(key="freshness_status", value=result)
        context["ti"].xcom_push(key="max_date", value=str(max_date))

        return result

    # ── Task 2: branch_on_freshness ────────────────────────────────────────────
    def branch_on_freshness(**context):
        """
        Pull the freshness status from XCom and return the task_id to execute next.
        """
        freshness = context["ti"].xcom_pull(task_ids="check_data_freshness", key="freshness_status")
        log.info("Branching based on freshness: %s", freshness)
        return "extract_orders" if freshness == "fresh" else "send_staleness_alert"

    # ── Task 3: extract_orders ─────────────────────────────────────────────────
    def extract_orders(**context):
        """
        Read the source CSV and push the row count to XCom.
        """
        df = pd.read_csv(DATA_PATH)
        row_count = len(df)
        log.info("Extracted %d rows from %s", row_count, DATA_PATH)
        context["ti"].xcom_push(key="rows_extracted", value=row_count)

    # ── Task 4: validate_and_transform ────────────────────────────────────────
    def validate_and_transform(**context):
        """
        Apply data quality checks and transformations:
        1. Drop rows where order_date is null or unparseable
        2. Drop rows where revenue is null or negative
        3. Standardize region and category to uppercase
        4. Drop duplicates
        5. Push the clean row count to XCom
        """
        df = pd.read_csv(DATA_PATH)
        rows_before = len(df)
        log.info("Starting validation with %d rows", rows_before)

        # Quality check 1: parse and drop rows with invalid dates
        df[DATE_COLUMN] = pd.to_datetime(df[DATE_COLUMN], errors="coerce")
        df = df.dropna(subset=[DATE_COLUMN])
        log.info("After date validation: %d rows remaining", len(df))

        # Quality check 2: drop rows with missing or negative revenue
        if "revenue" in df.columns:
            df["revenue"] = pd.to_numeric(df["revenue"], errors="coerce")
            df = df.dropna(subset=["revenue"])
            df = df[df["revenue"] >= 0]
            log.info("After revenue validation: %d rows remaining", len(df))

        # Transformation 1: standardize string columns to uppercase
        for col in ["region", "category", "status"]:
            if col in df.columns:
                df[col] = df[col].str.strip().str.upper()

        # Transformation 2: remove duplicate rows
        rows_before_dedup = len(df)
        df = df.drop_duplicates()
        duplicates_removed = rows_before_dedup - len(df)
        if duplicates_removed > 0:
            log.info("Removed %d duplicate rows", duplicates_removed)

        rows_clean = len(df)
        rows_dropped = rows_before - rows_clean
        log.info(
            "Validation complete: %d rows in, %d rows out, %d rows dropped",
            rows_before, rows_clean, rows_dropped,
        )

        # Store the clean DataFrame as a temp CSV for downstream tasks
        # (Do not push large DataFrames through XCom — use file paths instead)
        clean_path = "/tmp/clean_sales.csv"
        df.to_csv(clean_path, index=False)
        context["ti"].xcom_push(key="rows_clean", value=rows_clean)
        context["ti"].xcom_push(key="clean_path", value=clean_path)

    # ── Task 5: load_to_warehouse ──────────────────────────────────────────────
    def load_to_warehouse(**context):
        """
        Simulate a warehouse load by logging a grouped summary.
        In production, this would write to BigQuery, Snowflake, or PostgreSQL.
        """
        clean_path = context["ti"].xcom_pull(task_ids="validate_and_transform", key="clean_path")
        df = pd.read_csv(clean_path)

        log.info("Loading %d rows to warehouse (simulated)", len(df))

        # Group by region and category and log summary stats
        if "region" in df.columns and "revenue" in df.columns:
            summary = df.groupby("region").agg(
                row_count=("revenue", "count"),
                total_revenue=("revenue", "sum"),
            ).reset_index()
            log.info("Load summary by region:\n%s", summary.to_string(index=False))
        else:
            log.info("Load summary: %d total rows", len(df))

    # ── Task 6: send_success_notification ─────────────────────────────────────
    def send_success_notification(**context):
        """
        Log a structured success message including run_id, execution_date, and rows_processed.
        """
        run_id    = context.get("run_id", "unknown")
        exec_date = context.get("execution_date")
        rows      = context["ti"].xcom_pull(task_ids="validate_and_transform", key="rows_clean")

        log.info(
            "PIPELINE SUCCESS | run_id=%s | execution_date=%s | rows_processed=%s",
            run_id, exec_date, rows,
        )

    # ── Task 7: send_staleness_alert ──────────────────────────────────────────
    def send_staleness_alert(**context):
        """
        Log a structured staleness alert with the data age in days.
        """
        max_date_str = context["ti"].xcom_pull(task_ids="check_data_freshness", key="max_date")
        run_id = context.get("run_id", "unknown")

        if max_date_str:
            max_date = pd.to_datetime(max_date_str)
            age_days = (datetime.today() - max_date).days
        else:
            age_days = "unknown"

        log.warning(
            "DATA STALENESS ALERT | run_id=%s | Data is %s days old — pipeline skipped",
            run_id, age_days,
        )

    # ── Task 8: generate_audit_log ────────────────────────────────────────────
    def generate_audit_log(**context):
        """
        Write a JSON audit file to /tmp/pipeline_audit_{run_id}.json.
        Always runs regardless of which branch was taken.
        """
        run_id    = context.get("run_id", "unknown_run")
        exec_date = context.get("execution_date")

        # Pull data from XCom — these will be None if the stale branch ran
        rows_in   = context["ti"].xcom_pull(task_ids="extract_orders", key="rows_extracted")
        rows_out  = context["ti"].xcom_pull(task_ids="validate_and_transform", key="rows_clean")
        freshness = context["ti"].xcom_pull(task_ids="check_data_freshness", key="freshness_status")

        status = "success" if freshness == "fresh" else "stale_skip"

        audit_record = {
            "run_id": str(run_id),
            "execution_date": str(exec_date),
            "rows_in": rows_in if rows_in is not None else 0,
            "rows_out": rows_out if rows_out is not None else 0,
            "status": status,
            "timestamp": datetime.utcnow().isoformat() + "Z",
        }

        # Sanitize run_id for use in a filename (remove colons and plus signs)
        safe_run_id = str(run_id).replace(":", "_").replace("+", "_")
        audit_path  = os.path.join(AUDIT_DIR, f"pipeline_audit_{safe_run_id}.json")

        with open(audit_path, "w") as f:
            json.dump(audit_record, f, indent=2)

        log.info("Audit log written to %s", audit_path)
        log.info("Audit record: %s", json.dumps(audit_record, indent=2))

    # ── Task instances ─────────────────────────────────────────────────────────

    t_check = PythonOperator(
        task_id="check_data_freshness",
        python_callable=check_data_freshness,
        provide_context=True,
    )

    t_branch = BranchPythonOperator(
        task_id="branch_on_freshness",
        python_callable=branch_on_freshness,
        provide_context=True,
    )

    t_extract = PythonOperator(
        task_id="extract_orders",
        python_callable=extract_orders,
        provide_context=True,
    )

    t_validate = PythonOperator(
        task_id="validate_and_transform",
        python_callable=validate_and_transform,
        provide_context=True,
    )

    t_load = PythonOperator(
        task_id="load_to_warehouse",
        python_callable=load_to_warehouse,
        provide_context=True,
        sla=timedelta(hours=2),   # alert via sla_miss_callback if this task takes > 2 hours
    )

    t_success = PythonOperator(
        task_id="send_success_notification",
        python_callable=send_success_notification,
        provide_context=True,
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    t_stale = PythonOperator(
        task_id="send_staleness_alert",
        python_callable=send_staleness_alert,
        provide_context=True,
    )

    t_audit = PythonOperator(
        task_id="generate_audit_log",
        python_callable=generate_audit_log,
        provide_context=True,
        # Run the audit regardless of which branch executed
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    # ── Dependencies ───────────────────────────────────────────────────────────
    # Step 1: freshness check → branch decision
    t_check >> t_branch

    # Step 2a (fresh path): extract → validate → load → success notification
    t_branch >> t_extract >> t_validate >> t_load >> t_success

    # Step 2b (stale path): staleness alert
    t_branch >> t_stale

    # Step 3: audit runs after either branch completes
    [t_success, t_stale] >> t_audit


# ── Sample data generator ──────────────────────────────────────────────────────

def _generate_sample_csv(path: str, rows: int = 500) -> None:
    """
    Generate a sample sales CSV for testing.
    Call this manually if you don't have data from Module 9.
    """
    import random

    regions    = ["NORTH", "SOUTH", "EAST", "WEST"]
    categories = ["Electronics", "Clothing", "Food", "Furniture", "Sports"]
    statuses   = ["completed", "pending", "cancelled"]

    # Generate dates: 80% within the last day (fresh), 20% older (stale in some runs)
    today = datetime.today()
    records = []
    for i in range(rows):
        days_ago = random.choices([0, 1, random.randint(2, 30)], weights=[0.5, 0.3, 0.2])[0]
        order_date = today - timedelta(days=days_ago)
        records.append({
            "order_id":   f"ORD-{i+1000}",
            "order_date": order_date.strftime("%Y-%m-%d"),
            "region":     random.choice(regions),
            "category":   random.choice(categories),
            "revenue":    round(random.uniform(10.0, 5000.0), 2),
            "status":     random.choice(statuses),
        })

    df = pd.DataFrame(records)
    df.to_csv(path, index=False)
    print(f"Sample data written to {path} ({rows} rows)")


if __name__ == "__main__":
    # Run this block directly to generate sample data without starting Airflow
    _generate_sample_csv(DATA_PATH)
    print("Sample CSV generated. You can now load the DAG into Airflow.")
