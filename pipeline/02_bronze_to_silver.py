# Databricks notebook source
# MAGIC %md
# MAGIC # bronze_to_silver (job task 3)
# MAGIC
# MAGIC For each active table, read **only this batch** from bronze (`_batch_id`), then:
# MAGIC 1. Standardise: snake_case names, silver types, keep lineage columns
# MAGIC 2. Data quality: rejected rows -> `<silver_table>_quarantine`; warnings are counted
# MAGIC 3. **MERGE** tables: dedup by primary key (latest `source_updated_at`), then MERGE into silver,
# MAGIC    updating a row only when the incoming version is newer
# MAGIC 4. **FULL** tables: uniqueness check, then atomic overwrite
# MAGIC
# MAGIC Audit in `control.pipeline_runs` with layer = `silver`. The watermark is **not** moved here.
# MAGIC
# MAGIC **Run on its own:** set the `batch_id` widget to a batch that exists in bronze
# MAGIC (e.g. a `debug_...` batch from `01_source_to_bronze`).

# COMMAND ----------

import os, sys
SRC = os.path.join(os.path.abspath(os.path.join(os.getcwd(), "..")), "src")
if SRC not in sys.path:
    sys.path.insert(0, SRC)

from pyspark.sql import functions as F

from nyc_taxi.config import load_table_configs, fq
from nyc_taxi.plan import INIT_TASK_KEY
from nyc_taxi.quality import RULES, apply_rules
from nyc_taxi.silver import (standardise, silver_name, dedup_latest, assert_unique,
                             merge_into, overwrite, append_quarantine)
from nyc_taxi.audit import start_run, end_run

spark.conf.set("spark.sql.session.timeZone", "UTC")

# COMMAND ----------

# batch_id: widget (manual run) > task value from init_batch (job run)
dbutils.widgets.text("batch_id", "")
MISSING = "__MISSING__"

batch_id = dbutils.widgets.get("batch_id").strip()
if not batch_id:
    batch_id = dbutils.jobs.taskValues.get(taskKey=INIT_TASK_KEY, key="batch_id",
                                           default=MISSING, debugValue="")
    if batch_id == MISSING:
        raise RuntimeError(
            f"Task value batch_id from '{INIT_TASK_KEY}' not found: check the task key and dependencies"
        )
    if not batch_id:
        raise ValueError("Manual run: set the batch_id widget to a batch that exists in bronze")

print("batch_id:", batch_id)

# COMMAND ----------

results, failures = [], []

for cfg in load_table_configs(spark):
    name = cfg.table_name
    bronze, target = fq(cfg.bronze_table), fq(cfg.silver_table)
    key = silver_name(name, cfg.primary_key)

    start_run(spark, batch_id, name, "silver")
    try:
        batch = spark.table(bronze).filter(F.col("_batch_id") == batch_id)
        rows_read = batch.count()

        std = standardise(batch, name)
        passed, rejected = apply_rules(std, RULES.get(name, []))
        rows_rejected = append_quarantine(spark, rejected, f"{target}_quarantine", batch_id)
        rows_warned = passed.filter(F.size("_dq_warnings") > 0).count()
        clean = passed.drop("_dq_warnings")

        if cfg.is_incremental:
            latest = dedup_latest(clean, key, "source_updated_at")
            assert_unique(latest, key, name)
            m = merge_into(spark, latest, target, key, "source_updated_at")
            rows_written = m["inserted"] + m["updated"]
            detail = f"inserted={m['inserted']:,}, updated={m['updated']:,}"
        else:
            assert_unique(clean, key, name)
            rows_written = overwrite(clean, target)
            detail = "overwritten"

        end_run(spark, batch_id, name, "silver", "SUCCESS",
                rows_read=rows_read, rows_written=rows_written,
                rows_rejected=rows_rejected, rows_warned=rows_warned)
        results.append((name, target, rows_read, rows_written, rows_rejected, rows_warned,
                        "SUCCESS", detail))

    except Exception as e:
        end_run(spark, batch_id, name, "silver", "FAILED", error_message=str(e))
        results.append((name, target, None, None, None, None, "FAILED", str(e)[:200]))
        failures.append(name)

# COMMAND ----------

display(spark.createDataFrame(results,
    "table_name string, silver_table string, rows_read long, rows_written long, "
    "rows_rejected long, rows_warned long, status string, detail string"))

if failures:
    raise RuntimeError(f"Silver load failed for: {failures} (batch {batch_id})")