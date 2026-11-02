# Databricks notebook source
# MAGIC %md
# MAGIC # Source data profiling
# MAGIC
# MAGIC Profiles one full monthly TLC Yellow Taxi file from the landing volume, so the
# MAGIC Silver data quality rules and thresholds are based on measured data.
# MAGIC
# MAGIC Output: a findings table (check, rows, %, proposed rule, level) at the end.
# MAGIC Reads files only; writes nothing.

# COMMAND ----------

dbutils.widgets.text("month", "2025-01")
MONTH = dbutils.widgets.get("month")

from datetime import date
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark.conf.set("spark.sql.session.timeZone", "UTC")  # show TLC local times as stored

BASE = "/Volumes/nyc_taxi/landing/tlc_files"
year, mon = map(int, MONTH.split("-"))
MONTH_START = date(year, mon, 1)
MONTH_END = date(year + (mon == 12), mon % 12 + 1, 1)

MONEY = ["fare_amount", "extra", "mta_tax", "tip_amount", "tolls_amount",
         "improvement_surcharge", "total_amount", "congestion_surcharge",
         "Airport_fee", "cbd_congestion_fee"]

raw = spark.read.parquet(f"{BASE}/yellow/yellow_tripdata_{MONTH}.parquet")
zones = (spark.read.option("header", True)
              .csv(f"{BASE}/zones/taxi_zone_lookup.csv")
              .select(F.col("LocationID").cast("int").alias("LocationID")))

df = raw.withColumn(
    "duration_min",
    (F.unix_timestamp("tpep_dropoff_datetime") - F.unix_timestamp("tpep_pickup_datetime")) / 60.0,
)

TOTAL = df.count()
print(f"{MONTH}: {TOTAL:,} rows")

def pct(n):
    return round(100.0 * n / TOTAL, 4) if TOTAL else 0.0

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Nulls

# COMMAND ----------

nulls = df.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in raw.columns]).first().asDict()
display(spark.createDataFrame(
    [(c, n, pct(n)) for c, n in nulls.items() if n],
    "column string, null_rows long, null_pct double",
).orderBy(F.desc("null_rows")))

# Do the nullable columns go null together, and for which payment types / vendors?
NULL_GROUP = ["passenger_count", "RatecodeID", "store_and_fwd_flag", "congestion_surcharge", "Airport_fee"]
n_null = sum(F.col(c).isNull().cast("int") for c in NULL_GROUP)
display(df.withColumn("n_null_cols", n_null).groupBy("n_null_cols").count().orderBy("n_null_cols"))
display(df.filter(n_null == len(NULL_GROUP))
          .groupBy("payment_type", "VendorID").count()
          .orderBy(F.desc("count")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Negative money values

# COMMAND ----------

neg = df.select([F.sum((F.col(c) < 0).cast("int")).alias(c) for c in MONEY]).first().asDict()
display(spark.createDataFrame(
    [(c, n, pct(n)) for c, n in neg.items()],
    "column string, negative_rows long, negative_pct double",
).orderBy(F.desc("negative_rows")))

# Are negatives refunds / disputes / voids (payment_type 3, 4, 6) or bad data?
display(df.filter(F.col("total_amount") < 0)
          .groupBy("payment_type").count()
          .withColumn("pct_of_negative",
                      F.round(100 * F.col("count") / F.sum("count").over(Window.partitionBy()), 2))
          .orderBy("payment_type"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Distance and duration

# COMMAND ----------

PCTS = [0.001, 0.01, 0.5, 0.99, 0.999]
display(df.select(
    F.percentile_approx("trip_distance", PCTS).alias("distance_mi_p0.1_p1_p50_p99_p99.9"),
    F.percentile_approx("duration_min", PCTS).alias("duration_min_p0.1_p1_p50_p99_p99.9"),
    F.max("trip_distance").alias("max_distance_mi"),
    F.max("duration_min").alias("max_duration_min"),
))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Rule candidates (one pass over the data)

# COMMAND ----------

in_month = (F.col("tpep_pickup_datetime") >= F.lit(str(MONTH_START))) & \
           (F.col("tpep_pickup_datetime") < F.lit(str(MONTH_END)))
dst_gap = (F.to_date("tpep_pickup_datetime") == F.lit("2025-03-09")) & \
          (F.hour("tpep_pickup_datetime") == 2)
pu_known = df.join(zones.withColumnRenamed("LocationID", "PULocationID")
                        .withColumn("pu_ok", F.lit(1)), "PULocationID", "left")
checked = pu_known.join(zones.withColumnRenamed("LocationID", "DOLocationID")
                             .withColumn("do_ok", F.lit(1)), "DOLocationID", "left")

CHECKS = {
    # check name: (condition, proposed rule, level)
    "pickup_null":            (F.col("tpep_pickup_datetime").isNull(), "pickup NOT NULL", "reject"),
    "pickup_outside_month":   (~in_month, "pickup within file month", "reject"),
    "dropoff_before_pickup":  (F.col("duration_min") < 0, "dropoff >= pickup", "reject"),
    "duration_zero":          (F.col("duration_min") == 0, "duration > 0", "warn"),
    "duration_over_24h":      (F.col("duration_min") > 24 * 60, "duration <= 24 h", "warn"),
    "crosses_midnight":       (F.to_date("tpep_dropoff_datetime") > F.to_date("tpep_pickup_datetime"),
                               "valid; attribute to pickup date", "none"),
    "dst_gap_hour":           (dst_gap, "pickup not in 02:00-02:59 on DST start", "warn"),
    "distance_zero":          (F.col("trip_distance") == 0, "trip_distance > 0", "warn"),
    "distance_over_100mi":    (F.col("trip_distance") > 100, "trip_distance <= 100 mi", "warn"),
    "fare_negative":          (F.col("fare_amount") < 0, "fare_amount >= 0 (except refunds?)", "reject"),
    "total_negative":         (F.col("total_amount") < 0, "total_amount >= 0 (except refunds?)", "reject"),
    "passenger_zero":         (F.col("passenger_count") == 0, "passenger_count between 1 and 6", "warn"),
    "passenger_over_6":       (F.col("passenger_count") > 6, "passenger_count between 1 and 6", "warn"),
    "pu_location_unknown_id": (F.col("pu_ok").isNull(), "PULocationID exists in taxi_zones", "reject"),
    "do_location_unknown_id": (F.col("do_ok").isNull(), "DOLocationID exists in taxi_zones", "reject"),
    "pu_location_264_265":    (F.col("PULocationID").isin(264, 265), "Unknown / N/A zone", "warn"),
}

counts = checked.select([
    F.sum(F.when(cond, 1).otherwise(0)).alias(name) for name, (cond, _, _) in CHECKS.items()
]).first().asDict()

findings = spark.createDataFrame(
    [(name, counts[name], pct(counts[name]), rule, level)
     for name, (_, rule, level) in CHECKS.items()],
    "check string, rows long, pct double, proposed_rule string, level string",
)
display(findings.orderBy(F.desc("rows")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Categorical distributions

# COMMAND ----------

for col in ["VendorID", "payment_type", "RatecodeID", "passenger_count", "store_and_fwd_flag"]:
    display(df.groupBy(col).count()
              .withColumn("pct", F.round(100 * F.col("count") / F.lit(TOTAL), 3))
              .orderBy(col))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Findings
# MAGIC
# MAGIC Copy the findings table to the Notion task and decide, for each check:
# MAGIC - keep the proposed level, or change it based on the numbers above
# MAGIC   (e.g. if negatives are mostly `payment_type` 4 / 6, treat them as refunds, not bad data)
# MAGIC - the final rule goes into the DQ rules config (NYC-19)