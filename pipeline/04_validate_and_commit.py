# Databricks notebook source
# MAGIC %md
# MAGIC # validate_and_commit (job task 5)
# MAGIC
# MAGIC The last task of a batch. The watermark moves **only** if every check passes:
# MAGIC 1. **Audit:** every step of the batch (bronze, silver, gold) ran and succeeded
# MAGIC 2. **Per table:** Bronze rows = audit; Silver read every Bronze row; quarantine = rejected; Silver key unique
# MAGIC 3. **End state:** Silver = fact = daily summary = zone revenue (rows and money); fact key unique;
# MAGIC    every fact row joins to `dim_zone` and `dim_date`
# MAGIC
# MAGIC Then, for each incremental table, the watermark moves from this batch's `W_old` to `W_new`
# MAGIC (both read from the Bronze audit row). Audit in `control.pipeline_runs` with layer = `commit`.
# MAGIC
# MAGIC **Modes**
# MAGIC - **Job run** (batch id from `init_batch`): validate, then commit.
# MAGIC - **Manual run** (batch id from the widget): validate only, unless the `commit` widget is `true`.
# MAGIC - **`debug_` batches are never committed:** their window was not built for a real run.

# COMMAND ----------

import os, sys
SRC = os.path.join(os.path.abspath(os.path.join(os.getcwd(), "..")), "src")
if SRC not in sys.path:
    sys.path.insert(0, SRC)

from nyc_taxi.config import load_table_configs
from nyc_taxi.plan import INIT_TASK_KEY
from nyc_taxi.audit import start_run, end_run
from nyc_taxi.validate import run_checks, load_runs, batch_window, commit_table

spark.conf.set("spark.sql.session.timeZone", "UTC")

# COMMAND ----------

dbutils.widgets.text("batch_id", "")
dbutils.widgets.dropdown("commit", "false", ["false", "true"])
MISSING = "__MISSING__"

batch_id = dbutils.widgets.get("batch_id").strip()
if batch_id:
    mode = "manual"
else:
    mode = "job"
    batch_id = dbutils.jobs.taskValues.get(taskKey=INIT_TASK_KEY, key="batch_id",
                                           default=MISSING, debugValue="")
    if batch_id == MISSING:
        raise RuntimeError(
            f"Task value batch_id from '{INIT_TASK_KEY}' not found: check the task key and dependencies"
        )
    if not batch_id:
        raise ValueError("Manual run: set the batch_id widget")

do_commit = mode == "job" or dbutils.widgets.get("commit") == "true"
if do_commit and batch_id.startswith("debug_"):
    raise ValueError(f"Refusing to commit a watermark for debug batch {batch_id}")

print(f"batch_id: {batch_id} | mode: {mode} | commit: {do_commit}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Validate

# COMMAND ----------

configs = load_table_configs(spark)
checks = run_checks(spark, batch_id, configs)

display(spark.createDataFrame([(c.name, c.passed, c.detail) for c in checks],
                              "check string, passed boolean, detail string"))

failed = [c.name for c in checks if not c.passed]
print(f"{len(checks) - len(failed)}/{len(checks)} checks passed")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Commit watermarks

# COMMAND ----------

runs = load_runs(spark, batch_id)
incremental = [c for c in configs if c.is_incremental]

if failed:
    # Record the failure for every table whose watermark is held back, then stop the job
    for cfg in incremental:
        w_old, w_new = batch_window(runs, cfg.table_name) if (cfg.table_name, "bronze") in runs else (None, None)
        start_run(spark, batch_id, cfg.table_name, "commit", watermark_from=w_old, watermark_to=w_new)
        end_run(spark, batch_id, cfg.table_name, "commit", "FAILED",
                error_message="Validation failed: " + "; ".join(failed))
    raise RuntimeError(f"Validation failed, watermark NOT moved: {failed}")

if not do_commit:
    print("Dry run: all checks passed, watermark not moved (set commit = true to commit).")
    dbutils.notebook.exit("validated, not committed")

results = []
for cfg in incremental:
    w_old, w_new = batch_window(runs, cfg.table_name)
    start_run(spark, batch_id, cfg.table_name, "commit", watermark_from=w_old, watermark_to=w_new)
    try:
        outcome = commit_table(spark, batch_id, cfg, runs)
        end_run(spark, batch_id, cfg.table_name, "commit", "SUCCESS")
        results.append((cfg.table_name, "SUCCESS", outcome))
    except Exception as e:
        end_run(spark, batch_id, cfg.table_name, "commit", "FAILED", error_message=str(e))
        results.append((cfg.table_name, "FAILED", str(e)[:200]))

display(spark.createDataFrame(results, "table_name string, status string, detail string"))
if any(status == "FAILED" for _, status, _ in results):
    raise RuntimeError("Watermark commit failed for at least one table")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT table_name, last_watermark, last_batch_id, updated_at
# MAGIC FROM nyc_taxi.control.table_watermarks
# MAGIC ORDER BY table_name;
