# Databricks notebook source
# MAGIC %md
# MAGIC # source_to_bronze (job task 2)
# MAGIC
# MAGIC For each table in the batch plan:
# MAGIC - **MERGE** tables: extract rows with `W_old < updated_at <= W_new` from Azure SQL
# MAGIC - **FULL** tables: extract the whole table
# MAGIC
# MAGIC Then append to the bronze Delta table with `_batch_id`, `_ingested_at`, `_source_table`,
# MAGIC and record the run in `control.pipeline_runs` (layer = `bronze`).
# MAGIC
# MAGIC Re-running the same batch is safe: rows from that `_batch_id` are replaced, not duplicated.
# MAGIC The watermark is **not** moved here.
# MAGIC
# MAGIC **Run on its own (debugging):** without task values from `init_batch`, the notebook builds
# MAGIC its own plan and a `debug_` batch id.

# COMMAND ----------

import os, sys
SRC = os.path.join(os.path.abspath(os.path.join(os.getcwd(), "..")), "src")
if SRC not in sys.path:
    sys.path.insert(0, SRC)

from datetime import datetime

from nyc_taxi.config import SECRET_SCOPE, SECRET_KEY, TableConfig, fq
from nyc_taxi.source import load_connection, read_query
from nyc_taxi.plan import INIT_TASK_KEY, build_plan, new_batch_id
from nyc_taxi.bronze import extract_query, add_metadata, write_bronze
from nyc_taxi.audit import start_run, end_run

spark.conf.set("spark.sql.session.timeZone", "UTC")

# COMMAND ----------

conn = load_connection(dbutils, SECRET_SCOPE, SECRET_KEY)

batch_id = dbutils.jobs.taskValues.get(taskKey=INIT_TASK_KEY, key="batch_id",
                                       default=None, debugValue=None)
plan = dbutils.jobs.taskValues.get(taskKey=INIT_TASK_KEY, key="tables",
                                   default=None, debugValue=None)

# Task values from init_batch. default / debugValue must not be None:
#   debugValue -> returned when the notebook runs outside a job (interactive)
#   default    -> returned inside a job when init_batch values are not found
MISSING = "__MISSING__"
 
batch_id = dbutils.jobs.taskValues.get(taskKey=INIT_TASK_KEY, key="batch_id",
                                       default=MISSING, debugValue="")
plan = dbutils.jobs.taskValues.get(taskKey=INIT_TASK_KEY, key="tables",
                                   default=MISSING, debugValue=[])
 
if MISSING in (batch_id, plan):               # inside a job, but init_batch values not found
    raise RuntimeError(
        f"Task values from '{INIT_TASK_KEY}' not found: check the task key and dependencies in the job"
    )

if not batch_id or not plan:                  # interactive run without init_batch
    batch_id = "debug_" + new_batch_id()
    plan = build_plan(spark, conn)
    print("No task values found: built a debug plan")

print("batch_id:", batch_id)

# COMMAND ----------

PLAN_KEYS = set(TableConfig.__dataclass_fields__)
results, failures = [], []

for item in plan:
    cfg = TableConfig(**{k: item[k] for k in PLAN_KEYS})
    w_old, w_new = item["w_old"], item["w_new"]
    target = fq(cfg.bronze_table)

    start_run(spark, batch_id, cfg.table_name, "bronze",
              watermark_from=datetime.fromisoformat(w_old) if w_old else None,
              watermark_to=datetime.fromisoformat(w_new) if w_new else None)
    try:
        if cfg.is_incremental and w_old == w_new:
            n = 0                                  # nothing changed since the last batch
            print(f"{cfg.table_name}: no changes (W_old = W_new)")
        else:
            query = extract_query(cfg, w_old, w_new)
            print(f"{cfg.table_name}: {query}")
            df = add_metadata(read_query(spark, conn, query), batch_id, cfg)
            n = write_bronze(spark, df, target, batch_id)

        end_run(spark, batch_id, cfg.table_name, "bronze", "SUCCESS",
                rows_read=n, rows_written=n)
        results.append((cfg.table_name, target, n, "SUCCESS", None))

    except Exception as e:
        end_run(spark, batch_id, cfg.table_name, "bronze", "FAILED", error_message=str(e))
        results.append((cfg.table_name, target, None, "FAILED", str(e)[:200]))
        failures.append(cfg.table_name)

# COMMAND ----------

display(spark.createDataFrame(
    results, "table_name string, bronze_table string, rows long, status string, error string"))

# Fail the job task so silver / gold / commit do not run on a partial batch
if failures:
    raise RuntimeError(f"Bronze load failed for: {failures} (batch {batch_id})")