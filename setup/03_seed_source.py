# Databricks notebook source
# MAGIC %md
# MAGIC # NYC-5: Seed Azure SQL from TLC files in the landing volume
# MAGIC
# MAGIC Loads one month of Yellow Taxi trips into `dbo.taxi_trips`, and the zone lookup into `dbo.taxi_zones`.
# MAGIC This simulates the operational source system; it is **not** part of the pipeline.
# MAGIC
# MAGIC | Widget | Meaning |
# MAGIC | --- | --- |
# MAGIC | `month` | File month to load, e.g. `2025-01` |
# MAGIC | `load_zones` | `true` to (re)load `taxi_zones` (truncate + insert) |
# MAGIC | `sample_fraction` | `1.0` = full month; lower it if the load is too slow or uses too much free-tier compute |
# MAGIC | `force` | `true` to insert even if this month already has rows (creates duplicates) |
# MAGIC
# MAGIC `trip_id`, `created_at`, `updated_at` are filled by Azure SQL (IDENTITY / DEFAULT).

# COMMAND ----------

dbutils.widgets.text("month", "2025-01")
dbutils.widgets.dropdown("load_zones", "true", ["true", "false"])
dbutils.widgets.text("sample_fraction", "1.0")
dbutils.widgets.dropdown("force", "false", ["true", "false"])

MONTH = dbutils.widgets.get("month")
LOAD_ZONES = dbutils.widgets.get("load_zones") == "true"
SAMPLE_FRACTION = float(dbutils.widgets.get("sample_fraction"))
FORCE = dbutils.widgets.get("force") == "true"

# COMMAND ----------

import json
from datetime import date
from pyspark.sql import functions as F

# Keep timestamps as-is when writing to DATETIME2 (no time zone shift)
spark.conf.set("spark.sql.session.timeZone", "UTC")

BASE = "/Volumes/nyc_taxi/landing/tlc_files"

cfg = json.loads(dbutils.secrets.get("nyc-taxi", "azure-sql"))
JDBC_URL = (
    f"jdbc:sqlserver://{cfg['host']}:{cfg['port']};"
    f"database={cfg['database']};encrypt=true;trustServerCertificate=false;"
    "loginTimeout=90;"  # serverless DB may need time to resume from auto-pause
)
JDBC_PROPS = {
    "user": cfg["user"],
    "password": cfg["password"],
    "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver",
}

def read_sql(query: str):
    """Run a SELECT against Azure SQL and return a DataFrame."""
    return spark.read.jdbc(JDBC_URL, f"({query}) AS q", properties=JDBC_PROPS)

def write_sql(df, table: str, mode: str = "append", truncate: bool = False):
    """Write a DataFrame into an existing Azure SQL table (keeps our DDL)."""
    (df.write.format("jdbc")
       .option("url", JDBC_URL)
       .option("dbtable", table)
       .option("user", cfg["user"])
       .option("password", cfg["password"])
       .option("driver", JDBC_PROPS["driver"])
       .option("batchsize", 10000)
       .option("truncate", str(truncate).lower())  # overwrite = TRUNCATE, not DROP
       .mode(mode)
       .save())

print(read_sql("SELECT @@SERVERNAME AS server_name, DB_NAME() AS db_name").first())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Zones (FULL reload)

# COMMAND ----------

if LOAD_ZONES:
    zones = (spark.read.option("header", True)
                  .csv(f"{BASE}/zones/taxi_zone_lookup.csv")
                  .select(F.col("LocationID").cast("int"),
                          F.col("Borough"),
                          F.col("Zone"),
                          F.col("service_zone")))
    n_zones = zones.count()
    write_sql(zones, "dbo.taxi_zones", mode="overwrite", truncate=True)
    n_db = read_sql("SELECT COUNT(*) AS n FROM dbo.taxi_zones").first()["n"]
    print(f"Zones: file={n_zones}, db={n_db}")
    assert n_db == n_zones, "Zone count mismatch"
else:
    print("Skipped zones")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Trips (one month, append)

# COMMAND ----------

year, mon = map(int, MONTH.split("-"))
month_start = date(year, mon, 1)
month_end = date(year + (mon == 12), mon % 12 + 1, 1)

# Guard: do not load the same month twice
existing = read_sql(
    "SELECT COUNT(*) AS n FROM dbo.taxi_trips "
    f"WHERE tpep_pickup_datetime >= '{month_start}' AND tpep_pickup_datetime < '{month_end}'"
).first()["n"]

if existing > 0 and not FORCE:
    dbutils.notebook.exit(f"SKIPPED: {existing:,} trips for {MONTH} already in dbo.taxi_trips (set force=true to insert anyway)")

# COMMAND ----------

raw = spark.read.parquet(f"{BASE}/yellow/yellow_tripdata_{MONTH}.parquet")
if SAMPLE_FRACTION < 1.0:
    raw = raw.sample(fraction=SAMPLE_FRACTION, seed=42)

MONEY = ["fare_amount", "extra", "mta_tax", "tip_amount", "tolls_amount",
         "improvement_surcharge", "total_amount", "congestion_surcharge",
         "Airport_fee", "cbd_congestion_fee"]

def money(c):
    # Older files may not have every fee column: insert NULL instead of failing
    if c in raw.columns:
        return F.round(F.col(c), 2).cast("decimal(10,2)").alias(c)
    return F.lit(None).cast("decimal(10,2)").alias(c)

trips = raw.select(
    F.col("VendorID").cast("int"),
    F.col("tpep_pickup_datetime").cast("timestamp"),
    F.col("tpep_dropoff_datetime").cast("timestamp"),
    F.col("passenger_count").cast("int"),
    F.round("trip_distance", 2).cast("decimal(10,2)").alias("trip_distance"),
    F.col("RatecodeID").cast("int"),
    F.col("store_and_fwd_flag").cast("string"),
    F.col("PULocationID").cast("int"),
    F.col("DOLocationID").cast("int"),
    F.col("payment_type").cast("int"),
    *[money(c) for c in MONEY],
)

n_src = trips.count()
src_total = trips.agg(F.sum("total_amount")).first()[0]
print(f"Rows to insert: {n_src:,} | sum(total_amount) = {src_total}")

# COMMAND ----------

import time

before = read_sql("SELECT COUNT_BIG(*) AS n FROM dbo.taxi_trips").first()["n"]
t0 = time.time()

# Few partitions = few parallel connections: free-tier DB has at most 4 vCores
write_sql(trips.repartition(4), "dbo.taxi_trips", mode="append")

elapsed = time.time() - t0
after = read_sql("SELECT COUNT_BIG(*) AS n FROM dbo.taxi_trips").first()["n"]
inserted = after - before
print(f"Inserted {inserted:,} rows in {elapsed/60:.1f} min ({inserted/elapsed:,.0f} rows/s)")
assert inserted == n_src, f"Row count mismatch: source={n_src}, inserted={inserted}"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify

# COMMAND ----------

display(read_sql("""
    SELECT COUNT_BIG(*)            AS trips,
           MIN(trip_id)            AS min_trip_id,
           MAX(trip_id)            AS max_trip_id,
           MIN(tpep_pickup_datetime) AS min_pickup,
           MAX(tpep_pickup_datetime) AS max_pickup,
           SUM(total_amount)       AS sum_total_amount,
           MIN(updated_at)         AS min_updated_at,
           MAX(updated_at)         AS max_updated_at
    FROM dbo.taxi_trips
"""))

print(f"Done: month={MONTH}, rows={n_src:,}, minutes={elapsed/60:.1f}")