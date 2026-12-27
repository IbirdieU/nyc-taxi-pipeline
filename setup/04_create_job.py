# Databricks notebook source
# MAGIC %md
# MAGIC # Create / update the pipeline Job (NYC-27)
# MAGIC
# MAGIC Defines the Databricks Job in code with the Databricks SDK, so it can be recreated from Git.
# MAGIC Re-running this notebook **updates** the existing job (matched by name) instead of creating a copy.
# MAGIC
# MAGIC ```
# MAGIC init_batch → source_to_bronze → bronze_to_silver → silver_to_gold → validate_and_commit
# MAGIC ```
# MAGIC
# MAGIC | Setting | Value | Why |
# MAGIC | --- | --- | --- |
# MAGIC | Compute | Serverless (no cluster spec) | Free Edition runs notebook tasks on serverless |
# MAGIC | Notebook source | This Git folder (`WORKSPACE`) | Runs the code that is pulled into the Git folder |
# MAGIC | `max_concurrent_runs` | 1 | Two runs at once would read the same watermark and race to commit it |
# MAGIC | Queue | enabled | A second trigger waits for the running one instead of being skipped |
# MAGIC | Retries | bronze 2, other tasks 1 | Every task is idempotent, so a retry is safe; bronze talks to Azure SQL over the network |
# MAGIC | Schedule | none (run manually) | Test runs are triggered by hand; a schedule can be added later |
# MAGIC
# MAGIC **Creating the job does not run it.** The first run is Test Run 1 (NYC-31), after the debug data is removed.

# COMMAND ----------

import os, sys
SRC = os.path.join(os.path.abspath(os.path.join(os.getcwd(), "..")), "src")
if SRC not in sys.path:
    sys.path.insert(0, SRC)

from databricks.sdk import WorkspaceClient
from databricks.sdk.service import jobs

from nyc_taxi.plan import INIT_TASK_KEY   # task values are read from this task key

JOB_NAME = "nyc-taxi-incremental-pipeline"

# Repo root in the workspace = parent of this notebook's setup/ folder
ctx = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
this_notebook = ctx.notebookPath().get()            # .../nyc-taxi-pipeline/setup/04_create_job
REPO_ROOT = this_notebook.rsplit("/setup/", 1)[0]
print("Repo root:", REPO_ROOT)

# COMMAND ----------

def notebook_task(key: str, notebook: str, depends_on: str | None = None,
                  max_retries: int = 1, timeout_minutes: int = 60) -> jobs.Task:
    """One notebook task from pipeline/, running after `depends_on` (if any)."""
    return jobs.Task(
        task_key=key,
        notebook_task=jobs.NotebookTask(
            notebook_path=f"{REPO_ROOT}/pipeline/{notebook}",
            source=jobs.Source.WORKSPACE,
        ),
        depends_on=[jobs.TaskDependency(task_key=depends_on)] if depends_on else None,
        max_retries=max_retries,
        min_retry_interval_millis=60_000,     # wait 1 minute before a retry
        retry_on_timeout=False,
        timeout_seconds=timeout_minutes * 60,
    )


TASKS = [
    notebook_task(INIT_TASK_KEY,         "00_init_batch",          max_retries=1, timeout_minutes=15),
    notebook_task("source_to_bronze",    "01_source_to_bronze",    INIT_TASK_KEY,      max_retries=2),
    notebook_task("bronze_to_silver",    "02_bronze_to_silver",    "source_to_bronze"),
    notebook_task("silver_to_gold",      "03_silver_to_gold",      "bronze_to_silver"),
    notebook_task("validate_and_commit", "04_validate_and_commit", "silver_to_gold",   timeout_minutes=30),
]

SETTINGS = dict(
    name=JOB_NAME,
    description="Incremental Medallion pipeline: Azure SQL -> Bronze -> Silver -> Gold, "
                "then validate and commit the watermark.",
    tasks=TASKS,
    max_concurrent_runs=1,
    queue=jobs.QueueSettings(enabled=True),
    timeout_seconds=3 * 60 * 60,
    tags={"project": "nyc-taxi-pipeline"},
)

# COMMAND ----------

w = WorkspaceClient()
existing = list(w.jobs.list(name=JOB_NAME))

if len(existing) > 1:
    raise RuntimeError(f"{len(existing)} jobs named '{JOB_NAME}': delete the extra ones first")

if existing:
    job_id = existing[0].job_id
    w.jobs.reset(job_id=job_id, new_settings=jobs.JobSettings(**SETTINGS))
    action = "updated"
else:
    job_id = w.jobs.create(**SETTINGS).job_id
    action = "created"

print(f"Job {action}: {JOB_NAME} (job_id {job_id})")
print(f"{w.config.host.rstrip('/')}/jobs/{job_id}")

# COMMAND ----------

# Check what was saved
job = w.jobs.get(job_id=job_id)
display(spark.createDataFrame(
    [(t.task_key,
      ", ".join(d.task_key for d in (t.depends_on or [])),
      t.notebook_task.notebook_path,
      t.max_retries,
      t.timeout_seconds // 60)
     for t in job.settings.tasks],
    "task_key string, depends_on string, notebook string, max_retries int, timeout_min int"))
print("max_concurrent_runs:", job.settings.max_concurrent_runs,
      "| queue:", job.settings.queue.enabled if job.settings.queue else None)
