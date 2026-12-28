# Databricks notebook source
# MAGIC %md
# MAGIC # Verify simulated changes (Test Run 2, NYC-32)
# MAGIC
# MAGIC Reads `dbo.simulation_log` from Azure SQL and checks that every simulated change reached the
# MAGIC right place after the pipeline run:
# MAGIC
# MAGIC | change_type | Expected |
# MAGIC | --- | --- |
# MAGIC | `update_tip` | Silver and Gold carry the new `total_amount`, loaded by this batch |
# MAGIC | `bad_*` | In `silver.taxi_trips_quarantine` with the expected rule; **not** in Silver or Gold |
# MAGIC | `warn_*` | In Silver and Gold (warned, not rejected) |
# MAGIC
# MAGIC Set the `batch_id` widget to the batch of Test Run 2 (see `control.pipeline_runs`).

# COMMAND ----------

import os, sys
SRC = os.path.join(os.path.abspath(os.path.join(os.getcwd(), "..")), "src")
if SRC not in sys.path:
    sys.path.insert(0, SRC)

from nyc_taxi.config import SECRET_SCOPE, SECRET_KEY
from nyc_taxi.source import load_connection, read_query

spark.conf.set("spark.sql.session.timeZone", "UTC")

dbutils.widgets.text("batch_id", "")
BATCH_ID = dbutils.widgets.get("batch_id").strip()
if not BATCH_ID:
    raise ValueError("Set the batch_id widget to the Test Run 2 batch")

# Rule each bad row was designed to break (02_insert_bad_rows.sql)
EXPECTED_RULE = {
    "bad_dropoff_before_pickup": "dropoff_before_pickup",
    "bad_null_pickup": "pickup_null",
    "bad_unknown_location": "invalid_location_id",
}

# COMMAND ----------

conn = load_connection(dbutils, SECRET_SCOPE, SECRET_KEY)
sim_log = read_query(spark, conn, """
    SELECT sim_run, change_type, trip_id, old_total_amount, new_total_amount, logged_at
    FROM dbo.simulation_log
""")
sim_log.createOrReplaceTempView("sim_log")
display(spark.sql("SELECT sim_run, change_type, COUNT(*) AS rows FROM sim_log GROUP BY ALL ORDER BY sim_run"))

# COMMAND ----------

def scalar(sql: str):
    args = {"batch_id": BATCH_ID} if ":batch_id" in sql else None
    return spark.sql(sql, args=args).first()[0]

checks = []

def check(name, actual, expected):
    checks.append((name, actual == expected, f"actual {actual} / expected {expected}"))

# --- update_tip: new totals reached Silver and Gold in this batch --------------------------
n_updates = scalar("SELECT COUNT(*) FROM sim_log WHERE change_type = 'update_tip'")
check("update_tip: rows in simulation_log", n_updates, 1000)
check("update_tip: Silver has the new total, loaded by this batch", scalar("""
    SELECT COUNT(*) FROM sim_log l JOIN nyc_taxi.silver.taxi_trips s USING (trip_id)
    WHERE l.change_type = 'update_tip'
      AND s.total_amount = l.new_total_amount AND s._batch_id = :batch_id
"""), n_updates)
check("update_tip: Gold fact has the new total", scalar("""
    SELECT COUNT(*) FROM sim_log l JOIN nyc_taxi.gold.fact_trips f USING (trip_id)
    WHERE l.change_type = 'update_tip' AND f.total_amount = l.new_total_amount
"""), n_updates)

# --- bad_*: quarantined with the expected rule, absent from Silver and Gold ---------------
bad = spark.sql("""
    SELECT l.change_type, l.trip_id, q._dq_failed_rules, q._batch_id
    FROM sim_log l LEFT JOIN nyc_taxi.silver.taxi_trips_quarantine q USING (trip_id)
    WHERE l.change_type LIKE 'bad\\_%'
""").collect()
check("bad_*: rows in simulation_log", len(bad), len(EXPECTED_RULE))
for r in bad:
    rules = r["_dq_failed_rules"] or []
    checks.append((f"{r['change_type']}: quarantined by {EXPECTED_RULE.get(r['change_type'])}",
                   EXPECTED_RULE.get(r["change_type"]) in rules and r["_batch_id"] == BATCH_ID,
                   f"trip_id {r['trip_id']}, rules {list(rules)}, batch {r['_batch_id']}"))
check("bad_*: not in Silver", scalar("""
    SELECT COUNT(*) FROM sim_log l JOIN nyc_taxi.silver.taxi_trips s USING (trip_id)
    WHERE l.change_type LIKE 'bad\\_%'"""), 0)
check("bad_*: not in Gold fact", scalar("""
    SELECT COUNT(*) FROM sim_log l JOIN nyc_taxi.gold.fact_trips f USING (trip_id)
    WHERE l.change_type LIKE 'bad\\_%'"""), 0)

# --- warn_*: kept in Silver and Gold --------------------------------------------------------
n_warn = scalar("SELECT COUNT(*) FROM sim_log WHERE change_type LIKE 'warn\\_%'")
check("warn_*: rows in simulation_log", n_warn, 2)
check("warn_*: in Silver", scalar("""
    SELECT COUNT(*) FROM sim_log l JOIN nyc_taxi.silver.taxi_trips s USING (trip_id)
    WHERE l.change_type LIKE 'warn\\_%'"""), n_warn)
check("warn_*: in Gold fact", scalar("""
    SELECT COUNT(*) FROM sim_log l JOIN nyc_taxi.gold.fact_trips f USING (trip_id)
    WHERE l.change_type LIKE 'warn\\_%'"""), n_warn)
check("warn_*: not quarantined", scalar("""
    SELECT COUNT(*) FROM sim_log l JOIN nyc_taxi.silver.taxi_trips_quarantine q USING (trip_id)
    WHERE l.change_type LIKE 'warn\\_%'"""), 0)

display(spark.createDataFrame(checks, "check string, passed boolean, detail string"))
failed = [c[0] for c in checks if not c[1]]
print(f"{len(checks) - len(failed)}/{len(checks)} checks passed")
if failed:
    raise AssertionError(f"Simulation checks failed: {failed}")
