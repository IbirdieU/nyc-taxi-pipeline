# Databricks notebook source
# MAGIC %md
# MAGIC # silver_to_gold (job task 4)
# MAGIC
# MAGIC Builds the Gold layer from Silver:
# MAGIC - **Dimensions (NYC-22):** `dim_zone` from `silver.taxi_zones`, `dim_date` generated (2009–2030)
# MAGIC - Facts and summaries (NYC-23 to NYC-25): added next
# MAGIC
# MAGIC Dimensions are small, so they are rebuilt with an atomic overwrite every run.
# MAGIC Audit in `control.pipeline_runs` with layer = `gold`. The watermark is **not** moved here.
# MAGIC
# MAGIC **Run on its own:** set the `batch_id` widget (used for the audit rows).

# COMMAND ----------

import os, sys
SRC = os.path.join(os.path.abspath(os.path.join(os.getcwd(), "..")), "src")
if SRC not in sys.path:
    sys.path.insert(0, SRC)

from nyc_taxi.plan import INIT_TASK_KEY
from nyc_taxi.gold import GOLD, build_dim_zone, build_dim_date, overwrite_gold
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
        raise ValueError("Manual run: set the batch_id widget")

print("batch_id:", batch_id)

# COMMAND ----------

# Gold tables in build order: dimensions first, so facts can join to them
GOLD_BUILDS = [
    ("dim_zone", build_dim_zone),
    ("dim_date", build_dim_date),
]

results, failures = [], []

for name, build in GOLD_BUILDS:
    target = f"{GOLD}.{name}"
    start_run(spark, batch_id, name, "gold")
    try:
        n = overwrite_gold(build(spark), target)
        end_run(spark, batch_id, name, "gold", "SUCCESS", rows_written=n)
        results.append((name, target, n, "SUCCESS", None))
    except Exception as e:
        end_run(spark, batch_id, name, "gold", "FAILED", error_message=str(e))
        results.append((name, target, None, "FAILED", str(e)[:200]))
        failures.append(name)

display(spark.createDataFrame(
    results, "table_name string, gold_table string, rows long, status string, error string"))

if failures:
    raise RuntimeError(f"Gold load failed for: {failures} (batch {batch_id})")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Checks: every trip in Silver can join to the dimensions

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 1) Zone ids used by trips but missing from dim_zone (expect 0 rows)
# MAGIC SELECT loc, COUNT(*) AS trips
# MAGIC FROM (SELECT pu_location_id AS loc FROM nyc_taxi.silver.taxi_trips
# MAGIC       UNION ALL
# MAGIC       SELECT do_location_id FROM nyc_taxi.silver.taxi_trips) t
# MAGIC LEFT ANTI JOIN nyc_taxi.gold.dim_zone z ON t.loc = z.location_id
# MAGIC GROUP BY loc;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 2) Pickup dates outside dim_date (expect 0)
# MAGIC SELECT COUNT(*) AS trips_without_date
# MAGIC FROM nyc_taxi.silver.taxi_trips t
# MAGIC LEFT ANTI JOIN nyc_taxi.gold.dim_date d
# MAGIC   ON CAST(date_format(t.pickup_datetime, 'yyyyMMdd') AS INT) = d.date_key;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 3) dim_date sanity: 2025-01-01 is a Wednesday (day_of_week 3); key is unique
# MAGIC SELECT (SELECT day_of_week || ' ' || day_name FROM nyc_taxi.gold.dim_date WHERE date_key = 20250101) AS jan_1_2025,
# MAGIC        (SELECT COUNT(*) - COUNT(DISTINCT date_key) FROM nyc_taxi.gold.dim_date)            AS duplicate_keys,
# MAGIC        (SELECT COUNT(*) FROM nyc_taxi.gold.dim_zone WHERE is_unknown)                        AS unknown_zones;
