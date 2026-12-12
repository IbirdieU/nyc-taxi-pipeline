# Databricks notebook source
# MAGIC %md
# MAGIC # silver_to_gold (job task 4)
# MAGIC
# MAGIC Builds the Gold layer from Silver:
# MAGIC - **Dimensions (NYC-22):** `dim_zone` from `silver.taxi_zones`, `dim_date` generated (2009–2030).
# MAGIC   Small, so rebuilt with an atomic overwrite every run.
# MAGIC - **Fact (NYC-23):** `fact_trips`, one row per trip. Only the Silver rows inserted or updated
# MAGIC   by this batch (`_batch_id`) are MERGEd, with the same version guard as Silver.
# MAGIC - Summaries (NYC-24, NYC-25): added next
# MAGIC
# MAGIC Audit in `control.pipeline_runs` with layer = `gold`. The watermark is **not** moved here.
# MAGIC
# MAGIC **Run on its own:** set the `batch_id` widget to a batch that exists in Silver.

# COMMAND ----------

import os, sys
SRC = os.path.join(os.path.abspath(os.path.join(os.getcwd(), "..")), "src")
if SRC not in sys.path:
    sys.path.insert(0, SRC)

from nyc_taxi.plan import INIT_TASK_KEY
from nyc_taxi.gold import (GOLD, build_dim_zone, build_dim_date, overwrite_gold,
                           load_fact_trips)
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

def overwrite_step(name, build):
    """Step for a table rebuilt in full."""
    return lambda: {"rows_written": overwrite_gold(build(spark), f"{GOLD}.{name}")}

# Build order: dimensions first, then facts. Each step returns
# {"rows_written": n, optional "rows_read", optional "detail"}.
STEPS = [
    ("dim_zone",   overwrite_step("dim_zone", build_dim_zone)),
    ("dim_date",   overwrite_step("dim_date", build_dim_date)),
    ("fact_trips", lambda: load_fact_trips(spark, batch_id)),
]

results, failures = [], []

for name, step in STEPS:
    target = f"{GOLD}.{name}"
    start_run(spark, batch_id, name, "gold")
    try:
        r = step()
        end_run(spark, batch_id, name, "gold", "SUCCESS",
                rows_read=r.get("rows_read"), rows_written=r["rows_written"])
        results.append((name, target, r.get("rows_read"), r["rows_written"], "SUCCESS",
                        r.get("detail")))
    except Exception as e:
        end_run(spark, batch_id, name, "gold", "FAILED", error_message=str(e))
        results.append((name, target, None, None, "FAILED", str(e)[:200]))
        failures.append(name)

display(spark.createDataFrame(results,
    "table_name string, gold_table string, rows_read long, rows_written long, "
    "status string, detail string"))

if failures:
    raise RuntimeError(f"Gold load failed for: {failures} (batch {batch_id})")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Checks: dimensions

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

# COMMAND ----------

# MAGIC %md
# MAGIC ### Checks: fact_trips reconciles with Silver

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 4) Same rows and same money in Silver and Gold (expect diff = 0 on every line)
# MAGIC WITH s AS (SELECT COUNT(*) AS n, SUM(total_amount) AS amt FROM nyc_taxi.silver.taxi_trips),
# MAGIC      g AS (SELECT COUNT(*) AS n, SUM(total_amount) AS amt,
# MAGIC                   COUNT(*) - COUNT(DISTINCT trip_id) AS dupes
# MAGIC            FROM nyc_taxi.gold.fact_trips)
# MAGIC SELECT 'rows' AS metric, CAST(s.n AS DECIMAL(20,2)) AS silver, CAST(g.n AS DECIMAL(20,2)) AS gold,
# MAGIC        CAST(s.n - g.n AS DECIMAL(20,2)) AS diff
# MAGIC FROM s, g
# MAGIC UNION ALL
# MAGIC SELECT 'sum_total_amount', s.amt, g.amt, s.amt - g.amt FROM s, g
# MAGIC UNION ALL
# MAGIC SELECT 'duplicate_trip_id', 0, g.dupes, 0 - g.dupes FROM g;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 5) Revenue by payment type: reversals net out against charges
# MAGIC SELECT payment_type, payment_type_name,
# MAGIC        COUNT(*)                                   AS trips,
# MAGIC        SUM(CASE WHEN is_reversal THEN 1 ELSE 0 END) AS reversals,
# MAGIC        SUM(total_amount)                          AS net_total
# MAGIC FROM nyc_taxi.gold.fact_trips
# MAGIC GROUP BY payment_type, payment_type_name
# MAGIC ORDER BY payment_type;
