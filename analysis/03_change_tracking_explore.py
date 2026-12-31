# Databricks notebook source
# MAGIC %md
# MAGIC # Change Tracking: read CHANGETABLE from Databricks (NYC-45)
# MAGIC
# MAGIC Exploration only: the pipeline does not use Change Tracking (CT) yet. This notebook checks
# MAGIC that the pipeline's own connection (`read_query`, the `sqlserver` data source) can read CT,
# MAGIC and shows what an extract based on CT would return.
# MAGIC
# MAGIC Run after, in VS Code against Azure SQL:
# MAGIC 1. `source_sql/ddl/03_enable_change_tracking.sql`
# MAGIC 2. `source_sql/explore/01_change_tracking_walkthrough.sql` (inserts, updates and deletes synthetic trips)
# MAGIC
# MAGIC | Widget | Meaning |
# MAGIC | --- | --- |
# MAGIC | `from_version` | Read changes after this version. Empty = from the oldest version still kept (`min_valid_version`), i.e. everything CT still remembers. |
# MAGIC
# MAGIC **What to look for**
# MAGIC - The `sqlserver` data source wraps the query in a subquery; `CHANGETABLE` must work inside it.
# MAGIC - Deleted trips come back with `change_op = 'D'` and NULL in every column read from `taxi_trips`.
# MAGIC - One row per trip, however many times it changed.

# COMMAND ----------

import os, sys
SRC = os.path.join(os.path.abspath(os.path.join(os.getcwd(), "..")), "src")
if SRC not in sys.path:
    sys.path.insert(0, SRC)

from pyspark.sql import functions as F

from nyc_taxi.config import SECRET_SCOPE, SECRET_KEY
from nyc_taxi.source import load_connection, read_query

spark.conf.set("spark.sql.session.timeZone", "UTC")
conn = load_connection(dbutils, SECRET_SCOPE, SECRET_KEY)

dbutils.widgets.text("from_version", "")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Versions

# COMMAND ----------

info = read_query(spark, conn, """
SELECT CHANGE_TRACKING_CURRENT_VERSION()                              AS current_version,
       CHANGE_TRACKING_MIN_VALID_VERSION(OBJECT_ID('dbo.taxi_trips')) AS min_valid_version
""").first()

if info["min_valid_version"] is None:
    raise RuntimeError("Change Tracking is not enabled on dbo.taxi_trips: run 03_enable_change_tracking.sql")

raw = dbutils.widgets.get("from_version").strip()
from_version = int(raw) if raw else int(info["min_valid_version"])   # int(): only a number reaches the SQL

print(f"current_version   = {info['current_version']}")
print(f"min_valid_version = {info['min_valid_version']}")
print(f"from_version      = {from_version}")
if from_version < info["min_valid_version"]:
    print("from_version is older than min_valid_version: CT no longer has all changes since then. "
          "A pipeline in this position must reload the table in full.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Changes since `from_version`
# MAGIC Same shape a CT-based extract would use: CHANGETABLE for the keys, LEFT JOIN for the current
# MAGIC values (a deleted trip has no row left to join). `simulation_log` only labels the synthetic trips.

# COMMAND ----------

changes = read_query(spark, conn, f"""
SELECT ct.SYS_CHANGE_OPERATION        AS change_op,
       ct.SYS_CHANGE_VERSION          AS change_version,
       ct.SYS_CHANGE_CREATION_VERSION AS creation_version,
       ct.trip_id,
       t.tpep_pickup_datetime,
       t.total_amount,
       t.updated_at,
       (SELECT MAX(l.change_type) FROM dbo.simulation_log AS l
         WHERE l.trip_id = ct.trip_id AND l.change_type LIKE 'ct[_]insert[_]%') AS synthetic_label
FROM CHANGETABLE(CHANGES dbo.taxi_trips, {from_version}) AS ct
LEFT JOIN dbo.taxi_trips AS t ON t.trip_id = ct.trip_id
""")

display(changes.orderBy("change_version", "trip_id"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. What a pipeline would do with each row

# COMMAND ----------

summary = (changes
    .withColumn("silver_action",
                F.when(F.col("change_op") == "D", "delete from Silver")
                 .when(F.col("total_amount").isNull(), "skip: deleted after current_version was read")
                 .otherwise("upsert into Silver"))
    .groupBy("change_op", "silver_action").count()
    .orderBy("change_op"))
display(summary)
