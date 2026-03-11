# Lab: Automating ETL Processes with Airflow

**Module:** 10 — Automating Data Pipelines with Airflow and Fivetran
**Estimated Time:** 60 minutes
**Tools Required:** Apache Airflow (local or Docker), Python 3.8+

---

## Overview

In this lab, you'll extend the DAG you built in Module 9 to include production-grade features: retry logic, freshness branching, Slack-style failure notifications, and a JSON audit log. By the end, you'll have a complete Airflow pipeline that could be deployed to a real data engineering environment — one that handles failures gracefully, routes around stale data, and leaves a traceable audit trail.

---

## Learning Objectives

By completing this lab, you'll be able to:

- Configure retry strategies and SLA monitoring on production Airflow tasks.
- Implement `BranchPythonOperator` to route pipeline execution based on runtime data conditions.
- Write failure callbacks and audit logging to make pipelines observable and traceable.

---

## Setup

### Option A — Local Airflow (Python virtual environment)

```bash
# Create and activate a virtual environment
python3 -m venv airflow-env
source airflow-env/bin/activate

# Install Airflow (adjust Python version if needed)
pip install "apache-airflow==2.8.0" --constraint \
  "https://raw.githubusercontent.com/apache/airflow/constraints-2.8.0/constraints-3.11.txt"

# Initialize the database and create an admin user
airflow db init
airflow users create \
  --username admin --password admin \
  --firstname Admin --lastname User \
  --role Admin --email admin@example.com

# Start the scheduler and webserver (two separate terminals)
airflow scheduler
airflow webserver --port 8080
```

### Option B — Docker Compose (recommended)

```bash
# Download the official Docker Compose file
curl -LfO 'https://airflow.apache.org/docs/apache-airflow/2.8.0/docker-compose.yaml'

# Set the Airflow user ID (Linux only — skip on macOS)
echo -e "AIRFLOW_UID=$(id -u)" > .env

# Initialize and start
docker compose up airflow-init
docker compose up -d
```

Access the Airflow UI at `http://localhost:8080` (default credentials: `airflow` / `airflow`).

### Copy the Starter DAG

```bash
# Copy the starter DAG to your Airflow DAGs folder
cp data/dag_starter.py ~/airflow/dags/module10_pipeline.py
# Or, if using Docker:
cp data/dag_starter.py ./dags/module10_pipeline.py
```

---

## Part 1: Configure Retries, Default Args, and SLA

### Task 1 — Set up `default_args` with retries

Open `data/dag_starter.py` and fill in the `default_args` dictionary:

- Set `retries` to `3`
- Set `retry_delay` to `timedelta(minutes=5)`
- Set `email_on_failure` to `True`
- Wire up the `on_failure_callback` to the `send_failure_notification` function stub

```python
# TODO: Complete default_args
default_args = {
    "owner": "data-team",
    "retries": ...,
    "retry_delay": timedelta(minutes=...),
    "email_on_failure": ...,
    "on_failure_callback": send_failure_notification,
}
```

### Task 2 — Implement `check_data_freshness`

The function should:
1. Read a CSV file (use the sample path in the stub or a path from your Module 9 lab)
2. Find the maximum date in a date column
3. Compare it to `datetime.today() - timedelta(days=1)`
4. Return the string `"fresh"` if the data is recent, or `"stale"` if it is more than 1 day old
5. Push the result to XCom

### Task 3 — Implement `branch_on_freshness`

The `BranchPythonOperator` task should:
1. Pull the XCom value from `check_data_freshness`
2. Return `"extract_orders"` if fresh
3. Return `"send_staleness_alert"` if stale

### Task 4 — Complete `extract_orders`

Read the source CSV file and push the row count to XCom. Log the count to the task log.

### Task 5 — Complete `validate_and_transform`

Apply at least two data quality checks from your Module 9 work (e.g., drop rows where a key column is null, standardize a string column to uppercase). Log how many rows were dropped.

### Task 6 — Complete `load_to_warehouse`

Simulate a warehouse load by logging a summary of the cleaned data grouped by at least one categorical column (e.g., region or category).

### Task 7 — Complete `send_success_notification`

Log a structured success message that includes:
- The DAG run ID (`context["run_id"]`)
- The execution date
- The number of rows processed (pulled from XCom)

### Task 8 — Complete `generate_audit_log`

Write a JSON file to `/tmp/pipeline_audit_{run_id}.json` containing:
- `run_id`
- `execution_date`
- `rows_in`
- `rows_out`
- `status` (`"success"` or `"stale_skip"`)
- `timestamp`

---

## Part 2: SLA Configuration and Monitoring

### Task 9 — Add an SLA to a task

Add `sla=timedelta(hours=2)` to the `load_to_warehouse` task. Implement a stub `sla_miss_callback` on the DAG that logs a warning message when the SLA is missed.

```python
def handle_sla_miss(dag, task_list, blocking_task_list, slas, blocking_tis):
    """Called when any task in the DAG misses its SLA."""
    # TODO: log a warning or send an alert
    pass
```

### Task 10 — Review the retry configuration reference

Open `data/retry_config.json` and read the `"retry_strategies"` section. Answer these questions in `outputs/my_answers.md`:

1. Which retry strategy would you use for a task that calls a payment API with a strict rate limit of 10 requests per minute?
2. What is the difference between `on_retry_callback` and `on_failure_callback`? When does each fire?

---

## Part 3: Fivetran Concepts and Architecture

Open `data/fivetran_reference.json` and review the `"fivetran_vs_airflow"` and `"airflow_integration"` sections. Then answer the following in `outputs/my_answers.md`:

1. **Your company ingests data from Salesforce, a PostgreSQL database, and a custom REST API. Which would you use Fivetran for, which would you use Airflow for, and why?**

2. **Fivetran automatically handles schema changes (e.g., a new column added to a source table). How would you handle this in a custom Airflow DAG? What are the trade-offs?**

3. **Sketch (in words or a diagram) the architecture of a pipeline that uses both Fivetran and Airflow. What does each tool own?**

---

## Deliverables

Save your answers and code in `outputs/my_answers.md`:

- [ ] Task 1: `default_args` with retries, delay, and failure callback configured
- [ ] Task 2: `check_data_freshness` function returning `"fresh"` or `"stale"`
- [ ] Task 3: `branch_on_freshness` routing to the correct downstream task
- [ ] Tasks 4–6: Extract, validate/transform, and load functions implemented
- [ ] Task 7: Success notification logging run_id, execution date, and row count
- [ ] Task 8: `generate_audit_log` writing a JSON file to `/tmp/`
- [ ] Task 9: SLA configured on `load_to_warehouse` with `sla_miss_callback`
- [ ] Task 10: Retry strategy analysis questions answered in `my_answers.md`
- [ ] Part 3: Fivetran reflection questions answered in `my_answers.md`

---

## Stretch Goal (Optional)

Implement the `send_failure_notification` callback to actually post a message to a Slack webhook. You'll need:

1. A free Slack workspace and an Incoming Webhook URL (create one at `api.slack.com/apps`)
2. The `requests` library (`pip install requests`)
3. The message should include the DAG ID, task ID, execution date, and a link to the Airflow task log

Once working, test it by intentionally raising an exception in one of your task functions and triggering a manual DAG run.
