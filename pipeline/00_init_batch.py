# Databricks notebook source
# MAGIC %md
# MAGIC # NYC-11: init_batch (Job task 1)
# MAGIC
# MAGIC 1. Create a `batch_id` shared by every task of this job run.
# MAGIC 2. For each active table in `control.table_config`:
# MAGIC    - incremental (`MERGE`): read `W_old` from `table_watermarks`, read `W_new = MAX(updated_at)` from Azure SQL **now**
# MAGIC    - `FULL`: no watermark
# MAGIC 3. Publish `batch_id` and the per-table plan as task values for the next tasks.
# MAGIC
# MAGIC Reads only; changes no data. The watermark is committed later, by `04_validate_and_commit`.

# COMMAND ----------

# Make src/ importable (repo root = parent of pipeline/)
import os, sys
REPO_ROOT = os.path.abspath(os.path.join(os.getcwd(), ".."))
SRC = os.path.join(REPO_ROOT, "src")
if SRC not in sys.path:
    sys.path.insert(0, SRC)

from nyc_taxi.config import SECRET_SCOPE, SECRET_KEY, load_table_configs
from nyc_taxi.source import load_connection, get_max_watermark
from nyc_taxi.watermark import get_last_watermark

# COMMAND ----------

# Optional: pass a batch_id from the Job (e.g. {{job.run_id}}); empty = generate one
dbutils.widgets.text("batch_id", "")

import uuid
from datetime import datetime, timezone

spark.conf.set("spark.sql.session.timeZone", "UTC")   # watermarks are UTC

BATCH_ID = dbutils.widgets.get("batch_id").strip() or (
    datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S") + "_" + uuid.uuid4().hex[:6]
)
print("batch_id:", BATCH_ID)

# COMMAND ----------

conn = load_connection(dbutils, SECRET_SCOPE, SECRET_KEY)
configs = load_table_configs(spark)
if not configs:
    raise ValueError("No active tables in control.table_config")

plan = []
for cfg in configs:
    item = {**cfg.to_dict(), "w_old": None, "w_new": None}

    if cfg.is_incremental:
        w_old = get_last_watermark(spark, cfg.table_name)
        w_new = get_max_watermark(spark, conn, cfg)

        if w_new is None:           # empty source table: nothing to load
            w_new = w_old
        if w_new < w_old:           # source lost rows or clock moved back: stop, do not guess
            raise ValueError(
                f"{cfg.table_name}: source MAX({cfg.watermark_column}) = {w_new} "
                f"is older than committed watermark {w_old}"
            )
        item["w_old"] = w_old.isoformat()
        item["w_new"] = w_new.isoformat()

    plan.append(item)

# COMMAND ----------

# Publish for downstream tasks (task values must be JSON-serialisable)
dbutils.jobs.taskValues.set(key="batch_id", value=BATCH_ID)
dbutils.jobs.taskValues.set(key="tables", value=plan)

display(spark.createDataFrame(
    [(p["table_name"], p["load_type"], p["w_old"], p["w_new"],
      "no changes" if p["w_old"] is not None and p["w_old"] == p["w_new"] else "")
     for p in plan],
    "table_name string, load_type string, w_old string, w_new string, note string",
))