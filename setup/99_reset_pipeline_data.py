# Databricks notebook source
# MAGIC %md
# MAGIC # Reset pipeline data (development only)
# MAGIC
# MAGIC Removes what the pipeline has loaded so a test run can start from a clean state.
# MAGIC **Destructive:** set the `confirm` widget to `RESET` to run.
# MAGIC
# MAGIC | Scope | Drops | Audit (`pipeline_runs`) | Watermarks |
# MAGIC | --- | --- | --- | --- |
# MAGIC | `debug_only` | Bronze, Silver (incl. quarantine), Gold tables | deletes `debug_%` batches | must already be 1900-01-01, otherwise stops |
# MAGIC | `full` | same | deletes all rows | reset to 1900-01-01 |
# MAGIC
# MAGIC Never touches: the source database (Azure SQL), `control.table_config`, the landing volume,
# MAGIC or the tables' structure in `control`. Use `debug_only` before Test Run 1 (NYC-31).

# COMMAND ----------

import os, sys
SRC = os.path.join(os.path.abspath(os.path.join(os.getcwd(), "..")), "src")
if SRC not in sys.path:
    sys.path.insert(0, SRC)

from nyc_taxi.config import CATALOG, CONTROL

dbutils.widgets.dropdown("scope", "debug_only", ["debug_only", "full"])
dbutils.widgets.text("confirm", "")

scope = dbutils.widgets.get("scope")
if dbutils.widgets.get("confirm").strip() != "RESET":
    raise ValueError("Type RESET in the 'confirm' widget to run this notebook")
print("scope:", scope)

# COMMAND ----------

# Stop before deleting anything if a real batch has already moved a watermark
committed = spark.sql(f"""
    SELECT table_name, last_watermark, last_batch_id
    FROM {CONTROL}.table_watermarks
    WHERE last_watermark > TIMESTAMP '1900-01-01'
""").collect()

if committed and scope == "debug_only":
    raise RuntimeError(
        f"Watermarks already committed {[(r.table_name, str(r.last_watermark)) for r in committed]}. "
        "Dropping the data now would leave the watermark pointing at rows that no longer exist. "
        "Use scope = full to reset the watermark too."
    )

# COMMAND ----------

dropped = []
for schema in ("bronze", "silver", "gold"):
    for t in spark.sql(f"SHOW TABLES IN {CATALOG}.{schema}").collect():
        name = f"{CATALOG}.{schema}.{t.tableName}"
        spark.sql(f"DROP TABLE IF EXISTS {name}")
        dropped.append(name)

if scope == "full":
    spark.sql(f"DELETE FROM {CONTROL}.pipeline_runs")
    spark.sql(f"""
        UPDATE {CONTROL}.table_watermarks
        SET last_watermark = TIMESTAMP '1900-01-01', last_batch_id = NULL, updated_at = current_timestamp()
    """)
else:
    spark.sql(f"DELETE FROM {CONTROL}.pipeline_runs WHERE batch_id LIKE 'debug\\_%'")

print(f"Dropped {len(dropped)} tables:")
for name in dropped:
    print(" ", name)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- After the reset: no data tables, watermarks at 1900-01-01, audit rows left (0 for full)
# MAGIC SELECT 'bronze' AS schema_name, COUNT(*) AS tables FROM nyc_taxi.information_schema.tables WHERE table_schema = 'bronze'
# MAGIC UNION ALL SELECT 'silver', COUNT(*) FROM nyc_taxi.information_schema.tables WHERE table_schema = 'silver'
# MAGIC UNION ALL SELECT 'gold',   COUNT(*) FROM nyc_taxi.information_schema.tables WHERE table_schema = 'gold';

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT table_name, last_watermark, last_batch_id FROM nyc_taxi.control.table_watermarks;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS audit_rows_left FROM nyc_taxi.control.pipeline_runs;
