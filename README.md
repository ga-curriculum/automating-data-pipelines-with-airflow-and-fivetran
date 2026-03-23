
# Module 10: Automating Data Pipelines with Airflow and Fivetran

![Module 10 - Automating Data Pipelines](https://img.shields.io/badge/Module_10-Automating_Data_Pipelines-58A6FF?style=for-the-badge&logo=apache-airflow&logoColor=white)
![Duration](https://img.shields.io/badge/Duration-120_min-3FB950?style=for-the-badge)
![Tool - Apache Airflow](https://img.shields.io/badge/Tool-Apache_Airflow-017CEE?style=for-the-badge&logo=apache-airflow&logoColor=white)
![Level - Intermediate](https://img.shields.io/badge/Level-Intermediate-F78166?style=for-the-badge)

**Session Time:** 120 minutes

---

## Prerequisites

- Module 9: Data Pipelines and ETL Concepts
- Basic Python (functions, dictionaries, imports)
- Familiarity with the DAG concept from Module 9
- Apache Airflow installed (local or Docker)

---

## Table of Contents

1. [Learning Objectives](#learning-objectives)
2. [What You Will Learn](#what-you-will-learn)
3. [Section 1: Advanced DAG Patterns — Retries, Branching, and Dependencies](#section-1-advanced-dag-patterns--retries-branching-and-dependencies)
4. [Section 2: Fivetran — Managed Data Movement at Scale](#section-2-fivetran--managed-data-movement-at-scale)
5. [Section 3: Monitoring, Alerting, and Troubleshooting Pipelines](#section-3-monitoring-alerting-and-troubleshooting-pipelines)
6. [Wrap-Up Reflection](#wrap-up-reflection)
7. [Resources](#resources)

---

## Learning Objectives

By the end of this module, you'll be able to:

- Automate data pipelines using Airflow and Fivetran.
- Create and manage DAGs to orchestrate data movement.
- Monitor and troubleshoot automated workflows.

---

## What You Will Learn

Imagine a logistics company that needs to sync order data from five regional warehouses into a central analytics database every night at midnight. Before automation, an analyst would manually kick off each pipeline, watch for errors, and send a status email to the operations team. With Airflow and Fivetran, that entire workflow — extraction, validation, transformation, load, and notification — runs without human intervention, follows the same logic every single time, and pages the on-call engineer the moment something goes wrong.

In this module, you'll move beyond basic DAG construction (covered in Module 9) and into production-grade pipeline patterns: retry logic for transient failures, branching to handle different data states, Fivetran for managed connectors, and comprehensive monitoring so you always know the health of your pipelines.

By the end of the session, you'll have a DAG that checks data freshness, branches based on that result, applies transformations, loads to a warehouse, and writes an audit log — all while notifying your team on failure.

> 💡 **Big idea:** Automation doesn't just save time — it enforces consistency, so every pipeline run behaves identically whether it's Tuesday at 9am or Saturday at 3am.

---

## Section 1: Advanced DAG Patterns — Retries, Branching, and Dependencies

### Retry Configuration

In production, pipelines fail for reasons that have nothing to do with your code: a third-party API rate-limits your request, a network packet is dropped, a database connection times out for 2 seconds. Retries handle these **transient failures** — problems that resolve themselves if you wait and try again.

Airflow provides three retry-related parameters in `default_args` and at the task level:

| Parameter | What It Does | When to Use |
|---|---|---|
| `retries` | Maximum number of retry attempts after the first failure | Always set this in production; `3` is a sensible default |
| `retry_delay` | Fixed wait time between attempts (`timedelta` object) | When the failure source needs a predictable cooldown (e.g., API rate limits) |
| `retry_exponential_backoff` | Doubles the wait time with each attempt | When you want to avoid thundering-herd issues on a recovering upstream system |
| `on_retry_callback` | Calls a function every time a task is retried | Logging retry events, sending low-priority alerts, tracking retry counts |

```python
from datetime import timedelta

default_args = {
    "owner": "data-team",
    "retries": 3,                              # retry up to 3 times
    "retry_delay": timedelta(minutes=5),       # wait 5 minutes between attempts
    "retry_exponential_backoff": False,        # set True for exponential growth
    "email_on_failure": True,
    "email": ["data-alerts@company.com"],
}
```

> 🧠 **Key concept:** A retry is not the same as fixing the root cause. Use retries for transient failures (network blips, rate limits, brief service outages) — never for logic errors. If your transform task fails because of a null value in a required column, adding more retries won't help; you need to fix the validation step upstream.

### Branching with BranchPythonOperator

Real pipelines don't always follow a straight line. Sometimes the path through a DAG depends on runtime conditions: Is today a business day? Did the upstream API return fresh data or stale data? Is the file larger than 1GB (requiring a different processing path)?

`BranchPythonOperator` lets you route to different downstream tasks based on the return value of a Python function. The function must return the `task_id` (or a list of `task_ids`) of the next task to execute. All other branches are **skipped** — not failed.

```python
from airflow.operators.python import BranchPythonOperator

def decide_path(**context):
    # Pull the result pushed by the upstream task via XCom
    freshness = context["ti"].xcom_pull(task_ids="check_data_freshness")
    if freshness == "fresh":
        return "run_full_pipeline"   # task_id to execute if fresh
    else:
        return "send_staleness_alert"  # task_id to execute if stale

branch_task = BranchPythonOperator(
    task_id="branch_on_freshness",
    python_callable=decide_path,
    provide_context=True,
    dag=dag,
)
```

### Task Dependencies and Fan-Out / Fan-In

Beyond linear chains, Airflow supports complex dependency graphs using `>>` (downstream), `<<` (upstream), and list syntax for parallel execution.

```python
# Linear chain
extract >> transform >> load

# Fan-out: extract feeds two parallel tasks
extract >> [validate_orders, enrich_customers]

# Fan-in: two tasks must complete before join
[validate_orders, enrich_customers] >> join_datasets

# Complete fan-out / fan-in pattern
extract >> [validate_orders, enrich_customers] >> join_datasets >> load
```

When tasks downstream of a branch merge back into a single path, you must set `trigger_rule` explicitly — otherwise Airflow's default (`ALL_SUCCESS`) will cause the merge task to be skipped if any upstream branch was skipped.

```python
from airflow.utils.trigger_rule import TriggerRule

finalize = PythonOperator(
    task_id="generate_audit_log",
    python_callable=generate_audit_log,
    # Run if at least one upstream succeeded; tolerate the skipped branch
    trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    dag=dag,
)
```

### DAG Dependency Diagram

The diagram below shows both a simple linear pipeline and a complex fan-out / fan-in pattern, along with the key retry and monitoring parameters used in production:

![DAG Dependency Graph](assets/dag_dependency_graph.png)

### Mermaid: Branching DAG Decision Flow

The flowchart below illustrates how `BranchPythonOperator` routes execution based on a freshness check:

```mermaid
flowchart TD
    A[check_data_freshness] --> B{branch_on_freshness}
    B -- fresh --> C[run_full_pipeline]
    B -- stale --> D[send_staleness_alert]
    C --> E[load_warehouse]
    D --> F[skip_load]

    style A fill:#161B22,stroke:#58A6FF,color:#E6EDF3
    style B fill:#161B22,stroke:#E3B341,color:#E6EDF3
    style C fill:#161B22,stroke:#3FB950,color:#E6EDF3
    style D fill:#161B22,stroke:#F78166,color:#E6EDF3
    style E fill:#161B22,stroke:#3FB950,color:#E6EDF3
    style F fill:#161B22,stroke:#8B949E,color:#E6EDF3
```

### Follow-Along: Branching DAG with BranchPythonOperator

```python
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.utils.trigger_rule import TriggerRule

# ── Default arguments applied to every task ────────────────────────────────────
default_args = {
    "owner": "data-team",
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": True,
    "email": ["data-alerts@company.com"],
}

# ── DAG definition ─────────────────────────────────────────────────────────────
with DAG(
    dag_id="branching_freshness_check",
    default_args=default_args,
    schedule_interval="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["module-10", "branching"],
) as dag:

    def check_freshness(**context):
        """Simulate a freshness check — in production, query the source DB."""
        import random
        result = "fresh" if random.random() > 0.3 else "stale"
        # Push result to XCom so downstream tasks can read it
        context["ti"].xcom_push(key="freshness_status", value=result)
        return result

    def branch_logic(**context):
        """Return the task_id to execute based on the freshness status."""
        freshness = context["ti"].xcom_pull(task_ids="check_data_freshness")
        return "run_full_pipeline" if freshness == "fresh" else "send_staleness_alert"

    def run_pipeline(**context):
        print("Data is fresh — running full pipeline.")

    def send_alert(**context):
        print("Data is stale — sending alert to data team.")

    def load(**context):
        print("Loading data to warehouse.")

    def audit(**context):
        print("Writing audit log regardless of which branch ran.")

    # ── Tasks ──────────────────────────────────────────────────────────────────
    check = PythonOperator(
        task_id="check_data_freshness",
        python_callable=check_freshness,
        provide_context=True,
    )

    branch = BranchPythonOperator(
        task_id="branch_on_freshness",
        python_callable=branch_logic,
        provide_context=True,
    )

    pipeline = PythonOperator(
        task_id="run_full_pipeline",
        python_callable=run_pipeline,
        provide_context=True,
    )

    alert = PythonOperator(
        task_id="send_staleness_alert",
        python_callable=send_alert,
        provide_context=True,
    )

    load_task = PythonOperator(
        task_id="load_warehouse",
        python_callable=load,
        provide_context=True,
        # Only the successful branch feeds this task
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    audit_task = PythonOperator(
        task_id="generate_audit_log",
        python_callable=audit,
        provide_context=True,
        # Always run audit, regardless of which branch executed
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    # ── Dependencies ───────────────────────────────────────────────────────────
    check >> branch >> [pipeline, alert]
    pipeline >> load_task
    load_task >> audit_task
    alert >> audit_task
```

---

## Section 2: Fivetran — Managed Data Movement at Scale

### What Fivetran Does

Fivetran is a managed ELT (Extract, Load, Transform) platform. It provides pre-built connectors to 200+ data sources — SaaS applications, databases, event streams, files — and automatically replicates data into your destination data warehouse. You configure a connector once, set a sync schedule, and Fivetran handles schema detection, incremental updates, and schema drift automatically.

This is fundamentally different from Airflow: Fivetran manages the **extract and load** steps, while Airflow manages **orchestration and transformation scheduling**.

### Key Concepts

| Concept | Description |
|---|---|
| **Connector** | A pre-built integration between a source (e.g., Salesforce) and your warehouse |
| **Sync Mode** | How Fivetran moves data: full re-sync, incremental append, or history mode |
| **Schema normalization** | Fivetran maps source schemas to a consistent warehouse structure |
| **Transformation layer** | Post-load SQL transformations, often paired with dbt |
| **MAR** | Monthly Active Rows — the pricing unit Fivetran uses |

### Sync Modes Explained

| Sync Mode | Description | Best For |
|---|---|---|
| **Full re-sync** | Replaces the entire destination table on every sync | Small tables with frequent full changes |
| **Incremental append** | Only adds new or updated rows since the last sync | Large tables with append-only patterns (events, logs) |
| **History mode** | Keeps a full version history of every row change | Slowly changing dimensions, compliance use cases |

### Fivetran Architecture

```mermaid
graph LR
    subgraph Sources
        SF[Salesforce]
        ST[Stripe]
        PG[PostgreSQL]
        GA[Google Ads]
    end

    subgraph FP[Fivetran Platform]
        EX[Extract + Replicate]
    end

    subgraph Destinations
        SN[Snowflake]
        BQ[BigQuery]
        RS[Redshift]
    end

    DBT[dbt Transformations]

    SF --> EX
    ST --> EX
    PG --> EX
    GA --> EX
    EX --> SN
    EX --> BQ
    EX --> RS
    BQ --> DBT
    SN --> DBT

    style SF fill:#161B22,stroke:#F78166,color:#E6EDF3
    style ST fill:#161B22,stroke:#F78166,color:#E6EDF3
    style PG fill:#161B22,stroke:#F78166,color:#E6EDF3
    style GA fill:#161B22,stroke:#F78166,color:#E6EDF3
    style EX fill:#161B22,stroke:#58A6FF,color:#E6EDF3
    style SN fill:#161B22,stroke:#3FB950,color:#E6EDF3
    style BQ fill:#161B22,stroke:#3FB950,color:#E6EDF3
    style RS fill:#161B22,stroke:#3FB950,color:#E6EDF3
    style DBT fill:#161B22,stroke:#BC8CFF,color:#E6EDF3
```

### Fivetran vs Airflow

| Dimension | Fivetran | Airflow |
|---|---|---|
| **Primary role** | Managed extract + load | Workflow orchestration |
| **Maintenance overhead** | Very low — connectors are fully managed | Moderate — you write and maintain DAGs |
| **Supported sources** | 200+ pre-built connectors | Unlimited — anything with a Python hook |
| **Transformation** | Basic SQL transformations; usually paired with dbt | Full Python logic, any library |
| **Cost model** | Per MAR (monthly active rows) | Infrastructure cost (workers, scheduler) |
| **Best for** | SaaS data ingestion at scale with minimal engineering | Custom pipelines, complex branching, ML workflows |

> 💡 **Insight:** Fivetran handles the "extract and load" so your team can focus on the "transform" — the part that creates business value. Many modern data teams use Fivetran to ingest raw data and Airflow to schedule the dbt models that turn that raw data into analytics-ready tables.

### Follow-Along: Pairing Fivetran with Airflow

A common production pattern is to use Fivetran to sync raw data into your warehouse, then trigger dbt transformations via Airflow once the sync is complete.

```python
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.http.sensors.http import HttpSensor

default_args = {
    "owner": "data-team",
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
}

with DAG(
    dag_id="fivetran_then_dbt",
    default_args=default_args,
    schedule_interval="0 3 * * *",   # Run at 3am daily — after Fivetran sync window
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["module-10", "fivetran", "dbt"],
) as dag:

    def trigger_fivetran_sync(**context):
        """
        In production, use the Fivetran provider:
        pip install apache-airflow-providers-fivetran
        Then use: FivetranOperator(task_id=..., fivetran_conn_id=..., connector_id=...)

        Here we show the HTTP approach for environments without the provider installed.
        """
        import requests
        # Replace with your actual Fivetran API key and connector ID
        api_key = "YOUR_FIVETRAN_API_KEY"
        connector_id = "YOUR_CONNECTOR_ID"
        url = f"https://api.fivetran.com/v1/connectors/{connector_id}/sync"
        response = requests.post(url, auth=(api_key, api_key))
        response.raise_for_status()
        print(f"Fivetran sync triggered: {response.json()}")

    def run_dbt_transformations(**context):
        """
        Run dbt models after Fivetran has loaded raw data.
        In production, use the dbt Cloud operator or invoke dbt CLI.
        """
        import subprocess
        result = subprocess.run(
            ["dbt", "run", "--models", "staging+"],   # run staging models and all downstream
            capture_output=True, text=True
        )
        print(result.stdout)
        if result.returncode != 0:
            raise Exception(f"dbt run failed:\n{result.stderr}")

    def notify_success(**context):
        """Log pipeline completion — replace with Slack/PagerDuty in production."""
        print("Fivetran sync + dbt transformations completed successfully.")

    # ── Tasks ──────────────────────────────────────────────────────────────────
    trigger_sync = PythonOperator(
        task_id="trigger_fivetran_sync",
        python_callable=trigger_fivetran_sync,
        provide_context=True,
    )

    run_dbt = PythonOperator(
        task_id="run_dbt_transformations",
        python_callable=run_dbt_transformations,
        provide_context=True,
    )

    notify = PythonOperator(
        task_id="notify_success",
        python_callable=notify_success,
        provide_context=True,
    )

    # ── Dependencies ───────────────────────────────────────────────────────────
    trigger_sync >> run_dbt >> notify
```

---

## Section 3: Monitoring, Alerting, and Troubleshooting Pipelines

### The Airflow UI

The Airflow web UI is your primary observability tool. Key views:

| View | What to Use It For |
|---|---|
| **DAG view (Grid)** | See the history of all DAG runs — which succeeded, failed, or are running |
| **Graph view** | Visualize task dependencies and click into individual task states |
| **Task logs** | Read the stdout and stderr of any individual task execution |
| **XCom inspector** | Inspect values passed between tasks via XCom |
| **Browse > DAG Runs** | Filter runs by state, execution date, or run type |

### Callbacks

Airflow supports four callback types that fire at specific lifecycle events:

| Callback | When It Fires | Typical Use |
|---|---|---|
| `on_failure_callback` | Task fails after exhausting all retries | Page the on-call engineer; send a Slack alert |
| `on_success_callback` | Task completes successfully | Log completion metrics; update a status dashboard |
| `on_retry_callback` | Task is retried (before exhausting retries) | Log retry events; send a low-priority alert |
| `on_skipped_callback` | Task is skipped (e.g., downstream of a branch) | Audit skipped branches |

All callbacks receive a `context` dictionary containing the task instance, DAG run, and execution date.

### SLA Monitoring

An SLA (Service Level Agreement) in Airflow defines the maximum time a task should take to complete. If a task exceeds its SLA, Airflow calls the `sla_miss_callback` — it does **not** stop the task.

```python
from datetime import timedelta

with DAG(
    dag_id="sla_example",
    sla_miss_callback=handle_sla_miss,   # called when any task misses its SLA
    ...
) as dag:

    load_task = PythonOperator(
        task_id="load_to_warehouse",
        python_callable=load_to_warehouse,
        sla=timedelta(hours=2),   # alert if this task takes more than 2 hours
    )
```

> ⚠️ **Warning:** Always set `email_on_failure=True` and configure SMTP in `airflow.cfg` for production pipelines. Silent failures — pipelines that fail but don't notify anyone — are far more dangerous than noisy ones. A failure that no one knows about for 12 hours can corrupt downstream reports, break SLAs with customers, and erode trust in your data platform.

### External Monitoring

For production Airflow deployments, push metrics to an external monitoring system:

```ini
# airflow.cfg
[metrics]
statsd_on = True
statsd_host = localhost
statsd_port = 8125
statsd_prefix = airflow
```

This streams metrics like `airflow.task_duration`, `airflow.dag_processing.total_parse_time`, and `airflow.scheduler.heartbeat` to Datadog or Prometheus.

### Follow-Along: Slack Failure Callback

```python
import requests
from datetime import datetime

def send_slack_failure_alert(context):
    """
    Callback function that fires when a task fails.
    Pass this as on_failure_callback in default_args or at the task level.
    Replace SLACK_WEBHOOK_URL with your actual incoming webhook URL.
    """
    SLACK_WEBHOOK_URL = "https://hooks.slack.com/services/YOUR/WEBHOOK/URL"

    task_instance = context.get("task_instance")
    dag_id        = context.get("dag").dag_id
    task_id       = task_instance.task_id
    exec_date     = context.get("execution_date")
    log_url       = task_instance.log_url

    message = {
        "text": (
            f":red_circle: *Pipeline Failure*\n"
            f"*DAG:* `{dag_id}`\n"
            f"*Task:* `{task_id}`\n"
            f"*Execution Date:* `{exec_date}`\n"
            f"*Logs:* <{log_url}|View Logs>"
        )
    }

    response = requests.post(SLACK_WEBHOOK_URL, json=message, timeout=10)
    if response.status_code != 200:
        # Log but don't raise — a callback failure shouldn't mask the original error
        print(f"Slack notification failed: {response.status_code} {response.text}")

# ── Usage in default_args ──────────────────────────────────────────────────────
default_args = {
    "owner": "data-team",
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "on_failure_callback": send_slack_failure_alert,  # fires on every task failure
    "email_on_failure": True,
}
```

---

---

## AI Integration: Automating AI Pipelines with Airflow and Fivetran

![AI Integration](https://img.shields.io/badge/AI_Integration-Enabled-E3B341?style=for-the-badge&logo=anthropic&logoColor=white)

The advanced Airflow patterns you learned in this module — retries, SLAs, branching, and failure callbacks — are not optional features for AI pipelines. They are requirements. An AI system in production depends on data arriving on schedule, transformations completing correctly, and failures surfacing immediately. A model that trains on yesterday's data instead of today's makes systematically stale predictions, and a pipeline that fails silently can run for days before anyone notices.

### Automating Model Retraining with Airflow

Model performance degrades over time as real-world data drifts away from training data. The standard solution is scheduled retraining — a DAG that runs on a defined cadence, checks whether model performance has dropped below a threshold, and retrains if needed:

```python
from airflow.operators.python import BranchPythonOperator

def check_model_performance(**context):
    """
    Query the prediction accuracy from the last 7 days.
    If accuracy has dropped below threshold, trigger retraining.
    """
    accuracy = get_recent_model_accuracy(days=7)

    if accuracy < 0.82:   # threshold agreed with data science team
        return "retrain_model"
    else:
        return "skip_retraining"

with DAG("weekly_model_refresh", schedule_interval="@weekly", ...) as dag:

    check_performance = BranchPythonOperator(
        task_id="check_model_performance",
        python_callable=check_model_performance
    )

    retrain = PythonOperator(
        task_id="retrain_model",
        python_callable=run_training_job
    )

    skip = EmptyOperator(task_id="skip_retraining")

    deploy = PythonOperator(
        task_id="deploy_new_model",
        python_callable=deploy_model_to_serving,
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS
    )

    check_performance >> [retrain, skip] >> deploy
```

This uses the same `BranchPythonOperator` and `TriggerRule` patterns from this module — the only AI-specific logic is inside the Python callables.

### SLAs for AI Pipelines: Why Timing Matters for Models

The SLA concept from this module has a specific meaning for AI systems. If a training pipeline misses its SLA, the model running in production may be operating on stale features. If a prediction pipeline misses its SLA, business decisions that depend on those predictions (pricing, inventory, recommendations) are delayed. SLA violations in AI pipelines have direct business impact:

```python
from airflow.models import DAG
from datetime import timedelta

# Training pipeline must complete by 4am so the model is ready for the 9am business day
# If it misses the SLA, alert the data engineering team immediately
with DAG(
    dag_id="nightly_model_training",
    schedule_interval="0 1 * * *",    # starts at 1am
    sla_miss_callback=send_slack_sla_alert,
    default_args={
        "sla": timedelta(hours=3),    # must complete within 3 hours (by 4am)
        "retries": 2,
        "retry_delay": timedelta(minutes=10),
        "retry_exponential_backoff": True,
    }
) as dag:
    ...
```

### Using Fivetran to Sync External AI Data Sources

Many AI systems need data from external SaaS platforms — CRM data for customer churn models, ad platform data for attribution models, support ticket data for sentiment analysis. Fivetran handles the extraction of this data without custom connectors, and the Fivetran → dbt → Airflow pattern from this module applies directly:

```python
# Airflow DAG: wait for Fivetran to sync Salesforce CRM data,
# then build the features the churn model needs
with DAG("crm_churn_features", schedule_interval="@daily", ...) as dag:

    # Wait for Fivetran Salesforce sync to complete
    wait_for_crm_sync = FivetranSensor(
        task_id="wait_for_salesforce_sync",
        fivetran_conn_id="fivetran_default",
        connector_id="salesforce_crm",
        poke_interval=60          # check every 60 seconds
    )

    # Run dbt model that joins CRM data with order history
    build_churn_features = BashOperator(
        task_id="build_churn_features",
        bash_command="dbt run --models churn_features+"
    )

    # Trigger model retraining only if features built successfully
    trigger_training = TriggerDagRunOperator(
        task_id="trigger_model_training",
        trigger_dag_id="nightly_model_training"
    )

    wait_for_crm_sync >> build_churn_features >> trigger_training
```

> 🧠 **Key insight:** An AI system is only as reliable as the pipeline that feeds it. The retry logic protects against transient failures, the SLA alerts protect against silent delays, and the branch operators protect against retraining on bad data. Every reliability pattern you learned in this module has a direct equivalent in a production AI system — and skipping any of them is what causes a model to quietly degrade without anyone noticing.

---
### 🧪 Lab Preview: Automating ETL Processes with Airflow

In the companion lab for this module, you will:

1. **Configure** `default_args` with retry strategies, retry delays, and failure callbacks for a production DAG
2. **Implement** a `BranchPythonOperator` that checks data freshness and routes the pipeline to either extract or a staleness alert
3. **Complete** extract, validate/transform, and load task functions with logging and XCom communication
4. **Write** a success notification and a JSON audit log capturing rows processed, run ID, and pipeline status
5. **Add** an SLA to the load task and implement an `sla_miss_callback` that fires on deadline breaches
6. **Compare** Airflow and Fivetran and design a combined architecture for mixed ingestion scenarios

The lab is in [`Lab-Automating-ETL-Processes-with-Airflow/README.md`](./Lab-Automating-ETL-Processes-with-Airflow/README.md).

---

## Wrap-Up Reflection

1. **Scenario:** A fintech company's nightly settlement pipeline occasionally fails because a third-party payment API times out after 30 seconds. The pipeline must complete by 6am for the finance team's morning report. How would you configure retries, retry delay, and SLAs to handle transient timeouts gracefully without delaying the report? What would you set for `retries`, `retry_delay`, `retry_exponential_backoff`, and `sla`?

2. **Explain to a colleague:** A colleague says "we should just use Fivetran for everything and skip Airflow." How would you respond? What does Airflow enable that Fivetran cannot? What would you still use Fivetran for in a combined architecture?

3. **Looking ahead:** In Module 11, you'll containerize your pipeline infrastructure using Docker. What problems with local Airflow setups — dependency conflicts, environment inconsistency, "works on my machine" failures — might Docker solve? What new complexity might it introduce?

---

## Resources

**Core Reading**
- [Apache Airflow Documentation](https://airflow.apache.org/docs/)
- [Airflow Best Practices](https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html)
- [Fivetran Documentation](https://fivetran.com/docs)

**Deep Dives**
- [Astronomer: Production Airflow Guide](https://www.astronomer.io/guides/)
- [Modern Data Stack Blog — dbt Labs](https://www.getdbt.com/blog/)

**Interactive Practice**
- [Astronomer Learn — Free Airflow Tutorials](https://www.astronomer.io/learn/)
- [Fivetran Free Trial + Sample Connectors](https://www.fivetran.com/)

**Next in This Course**
- 📘 Module 11: Data Storage and Containerization with Docker and Kubernetes
