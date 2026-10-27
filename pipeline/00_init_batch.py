# Databricks notebook source
# MAGIC %md
# MAGIC # init_batch (job task 1)
# MAGIC
# MAGIC 1. Create a `batch_id` shared by every task of this job run.
# MAGIC 2. For each active table in `control.table_config`:
# MAGIC    - incremental (`MERGE`): `W_old` from `table_watermarks`, `W_new = MAX(updated_at)` in Azure SQL **now**
# MAGIC    - `FULL`: no watermark
# MAGIC 3. Publish `batch_id` and the per-table plan as task values for the next tasks.
# MAGIC
# MAGIC Reads only; changes no data. The watermark is committed later by `04_validate_and_commit`.

# COMMAND ----------

# Make src/ importable (repo root = parent of pipeline/)
import os, sys
SRC = os.path.join(os.path.abspath(os.path.join(os.getcwd(), "..")), "src")
if SRC not in sys.path:
    sys.path.insert(0, SRC)

from nyc_taxi.config import SECRET_SCOPE, SECRET_KEY
from nyc_taxi.source import load_connection
from nyc_taxi.plan import build_plan, new_batch_id

# COMMAND ----------

# Optional: pass a batch_id from the Job (e.g. {{job.run_id}}); empty = generate one
dbutils.widgets.text("batch_id", "")

spark.conf.set("spark.sql.session.timeZone", "UTC")   # watermarks are UTC

BATCH_ID = dbutils.widgets.get("batch_id").strip() or new_batch_id()
print("batch_id:", BATCH_ID)

# COMMAND ----------

conn = load_connection(dbutils, SECRET_SCOPE, SECRET_KEY)
plan = build_plan(spark, conn)

# Publish for downstream tasks (task values must be JSON-serialisable)
dbutils.jobs.taskValues.set(key="batch_id", value=BATCH_ID)
dbutils.jobs.taskValues.set(key="tables", value=plan)

display(spark.createDataFrame(
    [(p["table_name"], p["load_type"], p["w_old"], p["w_new"],
      "no changes" if p["w_old"] is not None and p["w_old"] == p["w_new"] else "")
     for p in plan],
    "table_name string, load_type string, w_old string, w_new string, note string",
))