# Instructor Guide — Module 10: Automating Data Pipelines with Airflow and Fivetran

---

## Session Overview

| Item | Detail |
|------|--------|
| Duration | 120 minutes |
| Format | Instruction + Lab |
| Tools | Apache Airflow (local or Docker) |
| Difficulty | Intermediate |

---

## Timing Breakdown

| Time | Activity |
|------|----------|
| 0:00 – 0:05 | Welcome & module framing |
| 0:05 – 0:25 | Advanced DAG Patterns — retries, branching, trigger rules |
| 0:25 – 0:45 | Fivetran — managed connectors, sync modes, Fivetran vs Airflow |
| 0:45 – 1:00 | Monitoring, alerting, SLAs, and Slack callbacks |
| 1:00 – 1:05 | Lab introduction and setup check |
| 1:05 – 1:55 | Lab: Automating ETL Processes with Airflow |
| 1:55 – 2:00 | Debrief & preview of Module 11 (Docker) |

---

## Key Concepts to Emphasise

1. **Retries are for transient failures only.** If a task fails because of a logic error — a null value, a schema mismatch, a bad join key — retries will never fix it. They just delay the alert. Retries are appropriate for network blips, rate limits, and brief service outages.

2. **BranchPythonOperator skips un-chosen branches — it does not fail them.** This distinction is critical because downstream tasks with the default `ALL_SUCCESS` trigger rule will also be skipped if any upstream task was skipped. Learners frequently misread a SKIPPED state as a pipeline problem.

3. **`trigger_rule` must be set correctly on merge tasks.** After a branch, any task that should run regardless of which branch executed needs `TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS`. Forgetting this is the single most common branching bug in production Airflow.

4. **Fivetran owns extract + load; Airflow owns orchestration and transformation scheduling.** These tools are complementary, not competing. A mature data stack often uses Fivetran to ingest raw data from SaaS sources, then Airflow to schedule the dbt runs that transform that data.

5. **SLAs in Airflow are advisory.** An SLA miss triggers a callback and logs a warning — it does not cancel or restart the task. Many learners expect SLA configuration to behave like a hard timeout, which it is not. If you need a hard timeout, use `execution_timeout` on the task.

---

## Common Misconceptions

**1. "More retries equals a more reliable pipeline."**
More retries actually masks systemic failures and delays the alert. If a pipeline is failing on every run, three retries means the team only finds out after three times the failure duration. The fix is better monitoring and alerting — not more retries. Encourage learners to think of retries as a last resort, not a safety net.

*How to address it:* Ask learners: "If a task fails 100% of the time, what does `retries=5` do?" Walk through the timeline: 5 retries × 5-minute delay = 25 extra minutes before the failure alert fires.

**2. "Fivetran replaces Airflow."**
Fivetran handles a specific, well-defined problem: replicating data from a source to a warehouse. It cannot run arbitrary Python code, trigger dbt models conditionally, implement custom branching logic, or orchestrate dependencies across systems. Airflow is a general-purpose workflow orchestrator. Most production data teams use both.

*How to address it:* Ask learners to think of a pipeline step that Fivetran cannot handle on its own — for example, "run a Python anomaly detection model on the loaded data and send a report only if anomalies are found."

**3. "The `execution_date` is when the DAG runs."**
This is one of the most persistent confusions in Airflow. The `execution_date` is the start of the **logical period being processed**, not the wall-clock time of execution. A daily DAG with `schedule_interval='@daily'` and `start_date=2024-01-01` will have its first run at `2024-01-02 00:00:00` — processing the data for `execution_date=2024-01-01`. This distinction is critical for backfilling and for any task that uses `execution_date` to filter source data.

*How to address it:* Draw a timeline on the board showing the gap between `execution_date`, `start_date`, and the actual run time. Use the Module 9 concept of scheduling windows to reinforce this.

---

## Discussion Prompts

**Prompt 1:** "Your e-commerce pipeline ingests order data from Shopify (a SaaS tool), a custom REST API your engineering team built, and a legacy PostgreSQL database on-premise. Which of these would you handle with Fivetran, and which would you build a custom Airflow DAG for? What factors influenced your decision?"

*(Expected discussion: Shopify → Fivetran connector; Custom REST API → Airflow + HttpOperator; Legacy PostgreSQL → could be either, but Fivetran has a connector; key factors: connector availability, schema stability, update frequency, team maintenance capacity.)*

**Prompt 2:** "A pipeline that loads nightly sales data to BigQuery is showing `SLA Miss` warnings in Airflow. The task eventually succeeds but takes 3.5 hours instead of the expected 2 hours. The SLA is set to `timedelta(hours=2)`. Walk through how you would investigate this. What information would you look at first?"

*(Expected discussion: Task logs → query execution time → BigQuery slot usage → upstream data volume growth → whether the SLA should be adjusted vs. the query optimized. Reinforce: SLA miss = callback fired, task still ran.)*

---

## Notes

**On `trigger_rule` complexity:**
Learners often find `trigger_rule` confusing because Airflow has seven possible values (`ALL_SUCCESS`, `ALL_FAILED`, `ALL_DONE`, `ONE_SUCCESS`, `ONE_FAILED`, `NONE_FAILED`, `NONE_FAILED_MIN_ONE_SUCCESS`). For Module 10, focus only on the two most relevant: `ALL_SUCCESS` (default — fine for linear pipelines) and `NONE_FAILED_MIN_ONE_SUCCESS` (required for post-branch merge tasks). The others can be covered in Module 15 when learners build more complex pipelines.

**On XCom size limits:**
XCom values are stored in the Airflow metadata database and are limited to approximately 1MB by default (48KB in older versions). Learners should never push DataFrames or large result sets through XCom. The correct pattern is to write intermediate results to a file or cloud storage, and push only the file path via XCom. The lab's `generate_audit_log` task demonstrates this correctly by writing to a JSON file.

**On production Airflow setup:**
For learners running Airflow locally, recommend the official Docker Compose setup from the Airflow documentation. Managed Airflow via Astronomer Cloud or Google Cloud Composer eliminates much of the infrastructure overhead and is the most common production deployment. Mention this briefly during the Fivetran section to reinforce the "managed vs. custom" tradeoff theme.

**On Fivetran lab exercises:**
Fivetran requires a paid account for most connectors. The lab covers Fivetran conceptually and through the `fivetran_reference.json` file. If learners have access to a Fivetran trial, encourage them to explore the UI and configure a sample connector (e.g., the Google Sheets connector, which is free to trial). Do not require Fivetran account creation as a lab deliverable.
