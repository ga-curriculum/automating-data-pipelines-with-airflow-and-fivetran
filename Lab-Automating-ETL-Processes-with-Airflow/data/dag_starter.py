"""
dag_starter.py — Module 10: Automating Data Pipelines with Airflow and Fivetran
Lab: Automating ETL Processes with Airflow

This starter DAG extends the Module 9 pipeline with:
- Retry logic and exponential backoff
- Freshness branching using BranchPythonOperator
- Failure and success callbacks
- SLA monitoring
- Audit logging

Instructions:
1. Copy this file to your Airflow DAGs directory (~/airflow/dags/ or ./dags/ for Docker)
2. Fill in each TODO section
3. Trigger a manual run from the Airflow UI and verify the task states
"""

import json
import logging
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.utils.trigger_rule import TriggerRule

# ── Logging setup ──────────────────────────────────────────────────────────────
log = logging.getLogger(__name__)

# ── Source data path ───────────────────────────────────────────────────────────
# Update this to point to your CSV file from Module 9, or use a stub path.
# The file should contain at least one date column and one categorical column.
DATA_PATH = "/tmp/raw_sales.csv"   # TODO: update to your actual data path
DATE_COLUMN = "order_date"          # TODO: update to your date column name
AUDIT_DIR = "/tmp"                  # directory where audit JSON files are written


# ── Callbacks ──────────────────────────────────────────────────────────────────

def send_failure_notification(context):
    """
    Called when a task fails after exhausting all retries.
    In production, replace the log statement with a Slack webhook call
    or PagerDuty alert (see the stretch goal in the lab README).
    """
    task_instance = context.get("task_instance")
    dag_id = context.get("dag").dag_id
    task_id = task_instance.task_id
    exec_date = context.get("execution_date")

    # TODO: (Stretch) Replace with a real Slack or PagerDuty notification
    log.error(
        "PIPELINE FAILURE | DAG: %s | Task: %s | Execution Date: %s",
        dag_id, task_id, exec_date,
    )


def handle_sla_miss(dag, task_list, blocking_task_list, slas, blocking_tis):
    """
    Called when any task in the DAG exceeds its configured SLA.
    Note: Airflow fires this callback but does NOT stop the task.
    """
    # TODO: Log a warning and optionally send an alert
    log.warning(
        "SLA MISS | DAG: %s | Affected tasks: %s",
        dag.dag_id,
        [t.task_id for t in blocking_task_list],
    )


# ── Default arguments ──────────────────────────────────────────────────────────

default_args = {
    "owner": "data-team",
    # TODO Task 1: Set retries to 3
    "retries": None,
    # TODO Task 1: Set retry_delay to 5 minutes using timedelta
    "retry_delay": None,
    # TODO Task 1: Enable email notifications on failure
    "email_on_failure": None,
    "email": ["data-alerts@company.com"],
    # TODO Task 1: Wire up the failure callback defined above
    "on_failure_callback": None,
}


# ── DAG definition ─────────────────────────────────────────────────────────────

with DAG(
    dag_id="module10_automating_etl",
    default_args=default_args,
    description="Module 10 lab DAG — retries, branching, notifications, audit logging",
    schedule_interval="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    # TODO Task 9: Wire up the SLA miss callback defined above
    sla_miss_callback=None,
    tags=["module-10", "lab"],
) as dag:

    # ── Task 1: check_data_freshness ───────────────────────────────────────────
    def check_data_freshness(**context):
        """
        Read the source CSV, find the maximum date in DATE_COLUMN,
        compare to yesterday, and return "fresh" or "stale".
        Push the result to XCom so branch_on_freshness can read it.

        Returns:
            str: "fresh" if max date >= yesterday, "stale" otherwise
        """
        # TODO Task 2:
        # 1. Import pandas (or use csv module)
        # 2. Read DATA_PATH
        # 3. Parse the date column
        # 4. Compute max_date
        # 5. Compare to datetime.today() - timedelta(days=1)
        # 6. Push result to XCom: context["ti"].xcom_push(key="freshness", value=result)
        # 7. Return the result string

        raise NotImplementedError("TODO: implement check_data_freshness")

    # ── Task 2: branch_on_freshness ────────────────────────────────────────────
    def branch_on_freshness(**context):
        """
        Pull the freshness status from XCom and return the task_id to execute next.

        Returns:
            str: "extract_orders" if fresh, "send_staleness_alert" if stale
        """
        # TODO Task 3:
        # freshness = context["ti"].xcom_pull(task_ids="check_data_freshness")
        # return "extract_orders" if freshness == "fresh" else "send_staleness_alert"

        raise NotImplementedError("TODO: implement branch_on_freshness")

    # ── Task 3: extract_orders ─────────────────────────────────────────────────
    def extract_orders(**context):
        """
        Read raw_sales.csv (or your Module 9 data file) and push the row count to XCom.
        Log the number of rows extracted.

        XCom key: "rows_extracted"
        """
        # TODO Task 4:
        # 1. Read DATA_PATH into a DataFrame
        # 2. Log the row count
        # 3. Push row count to XCom
        # 4. Optionally push the file path so downstream tasks can re-read it

        raise NotImplementedError("TODO: implement extract_orders")

    # ── Task 4: validate_and_transform ────────────────────────────────────────
    def validate_and_transform(**context):
        """
        Apply data quality checks and transformations from Module 9:
        - Drop rows where a key column is null
        - Standardize string columns (e.g., region.str.upper())
        - Cast date columns to datetime
        - Remove duplicate rows

        Push the clean row count to XCom as "rows_clean".
        Log how many rows were dropped.
        """
        # TODO Task 5:
        # 1. Read the source file (re-read or pull file path from XCom)
        # 2. Apply at least 2 quality checks
        # 3. Log rows_before and rows_after
        # 4. Push rows_clean count to XCom

        raise NotImplementedError("TODO: implement validate_and_transform")

    # ── Task 5: load_to_warehouse ──────────────────────────────────────────────
    def load_to_warehouse(**context):
        """
        Simulate a warehouse load by logging a grouped summary of the clean data.
        In production, this would write to BigQuery, Snowflake, or PostgreSQL.

        Log summary stats grouped by at least one categorical column.
        """
        # TODO Task 6:
        # 1. Re-read the (transformed) data
        # 2. Group by a categorical column (e.g., region, category)
        # 3. Log count and total revenue per group
        # 4. Log total rows loaded

        raise NotImplementedError("TODO: implement load_to_warehouse")

    # ── Task 6: send_success_notification ─────────────────────────────────────
    def send_success_notification(**context):
        """
        Log a structured success message including:
        - run_id (context["run_id"])
        - execution_date
        - rows_processed (pulled from XCom)

        In production, replace with a Slack or email notification.
        """
        # TODO Task 7:
        # run_id = context.get("run_id")
        # exec_date = context.get("execution_date")
        # rows = context["ti"].xcom_pull(task_ids="validate_and_transform", key="rows_clean")
        # log.info("SUCCESS | run_id=%s | exec_date=%s | rows=%s", run_id, exec_date, rows)

        raise NotImplementedError("TODO: implement send_success_notification")

    # ── Task 7: send_staleness_alert ──────────────────────────────────────────
    def send_staleness_alert(**context):
        """
        Log a structured alert that data is stale.
        Include the data age in days in the log message.

        In production, this would page the data engineering team.
        """
        # TODO: Log a warning with data age information
        # Hint: pull the max_date from XCom if you stored it, or compute it here

        raise NotImplementedError("TODO: implement send_staleness_alert")

    # ── Task 8: generate_audit_log ────────────────────────────────────────────
    def generate_audit_log(**context):
        """
        Write a JSON audit file to /tmp/pipeline_audit_{run_id}.json.

        The file should contain:
        {
            "run_id": "...",
            "execution_date": "...",
            "rows_in": ...,
            "rows_out": ...,
            "status": "success" or "stale_skip",
            "timestamp": "..."
        }
        """
        # TODO Task 8:
        # 1. Pull rows_in from XCom (task: extract_orders, key: rows_extracted)
        # 2. Pull rows_out from XCom (task: validate_and_transform, key: rows_clean)
        # 3. Determine status from the freshness XCom value
        # 4. Build the audit dictionary
        # 5. Write to /tmp/pipeline_audit_{run_id}.json
        # 6. Log the file path

        raise NotImplementedError("TODO: implement generate_audit_log")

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
        # TODO Task 9: Add sla=timedelta(hours=2) here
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
        # Always run the audit, regardless of which branch executed
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    # ── Dependencies ───────────────────────────────────────────────────────────
    # Freshness check → branch decision
    t_check >> t_branch

    # Fresh branch: extract → validate → load → success notification
    t_branch >> t_extract >> t_validate >> t_load >> t_success

    # Stale branch: staleness alert
    t_branch >> t_stale

    # Audit runs after either branch completes
    [t_success, t_stale] >> t_audit
