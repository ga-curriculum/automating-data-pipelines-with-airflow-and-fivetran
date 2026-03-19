# Lab Answers: Automating ETL Processes with Airflow

**Name:**
**Date:**
**Module:** 10 — Automating Data Pipelines with Airflow and Fivetran

---

## Task 1 — Configure Retries and Default Args

**Code:**
```python
# paste your code here
```

**What retry strategy did you choose and why?**
>

---

## Task 2 — Implement the Freshness Check

**Code:**
```python
# paste your code here
```

**How did you determine the threshold for "fresh" vs. "stale" data? What would change if your pipeline ran weekly instead of daily?**
>

---

## Task 3 — Implement Branch on Freshness

**Code:**
```python
# paste your code here
```

**What happens to the tasks in the un-chosen branch? Are they marked FAILED or SKIPPED? Why does this distinction matter?**
>

---

## Task 4 — Extract Orders

**Code:**
```python
# paste your code here
```

**How many rows did your extract task return? How did you push that count to XCom?**
>

---

## Task 5 — Validate and Transform

**Code:**
```python
# paste your code here
```

**Which data quality checks did you apply? How many rows were dropped, and what caused those rows to fail validation?**
>

---

## Task 6 — Load to Warehouse

**Code:**
```python
# paste your code here
```

**What grouping did you use for the load summary? Paste a sample of the log output here.**
>

---

## Task 7 — Send Success Notification

**Code:**
```python
# paste your code here
```

**What information did you include in the success message? Why is the run_id important for traceability?**
>

---

## Task 8 — Generate Audit Log

**Code:**
```python
# paste your code here
```

**Sample audit log JSON output:**
```json
// paste here
```

**What fields would you add to this audit log for a production pipeline serving a compliance team?**
>

---

## Task 9 — SLA Configuration

**Code:**
```python
# paste your code here
```

**What happens when an SLA is missed in Airflow? Does the task stop, or does it continue running? How is this different from execution_timeout?**
>

---

## Task 10 — Retry Strategy Analysis

**From retry_config.json — which retry strategy would you use for a task that calls a payment API with a rate limit of 10 requests per minute?**
>

**What is the difference between on_retry_callback and on_failure_callback? When does each fire?**
>

---

## Part 2 — Fivetran vs Airflow Reflection

**1. Your company ingests data from Salesforce, a PostgreSQL database, and a custom REST API. Which would you use Fivetran for, which would you use Airflow for, and why?**
>

**2. Fivetran automatically handles schema changes (e.g., a new column added to a source table). How would you handle this in a custom Airflow DAG? What are the trade-offs?**
>

**3. Sketch the architecture of a pipeline that uses both Fivetran and Airflow. What does each tool own?**
>

---

## AI Reflection

Take the DAG you wrote in this lab and use an AI assistant to review it. Paste your DAG code and ask:

> *"Review this Airflow DAG and suggest improvements for reliability, error handling, and observability. Focus on: retry configuration, callback usage, XCom size management, and any anti-patterns you see."*

**What improvements did the AI suggest?**

> Your answer:

**Did you agree with all of the suggestions? Were any of them incorrect or inappropriate for your use case?**

> Your answer:

**What does this exercise reveal about using AI for code review versus using it for code generation?**

> Your answer:

---

## Final Reflection

**One thing that clicked for you in this lab:**
>

**One thing you are still unsure about:**
>

**One question you want to bring to the next class:**
>
