"""Silver -> Gold: dimensions and facts for reporting.

Gold tables are built from Silver only (never from Bronze or the source).
Trip times are NYC local time, so dates in Gold are NYC business dates.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, Window, functions as F

from .audit import RUNS
from .config import CATALOG
from .quality import UNKNOWN_ZONE_IDS
from .silver import merge_into

GOLD = f"{CATALOG}.gold"
SILVER = f"{CATALOG}.silver"

# dim_date covers every pickup date that can pass the DQ rules (pickup_out_of_range
# rejects anything before 2009) plus room for future loads.
DATE_START, DATE_END = "2009-01-01", "2030-12-31"


def build_dim_zone(spark) -> DataFrame:
    """One row per TLC zone, from silver.taxi_zones (FULL load, always the latest list)."""
    return (spark.table(f"{SILVER}.taxi_zones")
            .select(
                "location_id",
                "borough",
                "zone",
                "service_zone",
                F.col("location_id").isin(*UNKNOWN_ZONE_IDS).alias("is_unknown"),
            ))


def build_dim_date(spark) -> DataFrame:
    """Calendar table with an integer key yyyymmdd. Generated, not read from Silver."""
    days = spark.sql(
        f"SELECT explode(sequence(DATE'{DATE_START}', DATE'{DATE_END}', INTERVAL 1 DAY)) AS date"
    )
    dow = F.dayofweek("date")                      # Spark: Sunday = 1 ... Saturday = 7
    return days.select(
        F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"),
        "date",
        F.year("date").alias("year"),
        F.quarter("date").alias("quarter"),
        F.month("date").alias("month"),
        F.date_format("date", "MMMM").alias("month_name"),
        F.dayofmonth("date").alias("day_of_month"),
        ((dow + 5) % 7 + 1).alias("day_of_week"),  # ISO: Monday = 1 ... Sunday = 7
        F.date_format("date", "EEEE").alias("day_name"),
        F.weekofyear("date").alias("week_of_year"),
        dow.isin(1, 7).alias("is_weekend"),
    )


# TLC data dictionary: payment_type codes
PAYMENT_TYPES = {
    0: "Flex Fare", 1: "Credit card", 2: "Cash", 3: "No charge",
    4: "Dispute", 5: "Unknown", 6: "Voided trip",
}

MONEY_COLS = ["fare_amount", "extra", "mta_tax", "tip_amount", "tolls_amount",
              "improvement_surcharge", "congestion_surcharge", "airport_fee",
              "cbd_congestion_fee", "total_amount"]


def date_key(col: str):
    """Integer yyyymmdd key from a timestamp column (NYC business date)."""
    return F.date_format(col, "yyyyMMdd").cast("int")


def batch_window_start(spark, batch_id: str):
    """W_old that this batch used for taxi_trips, from its Bronze audit row.

    Returned as text rendered in the session time zone (UTC) and cast back in Spark,
    so the value never goes through a Python datetime (whose conversion depends on
    the machine's local time zone).
    """
    row = spark.sql(
        f"SELECT CAST(watermark_from AS STRING) AS w FROM {RUNS} "
        "WHERE batch_id = :batch_id AND table_name = 'taxi_trips' AND layer = 'bronze'",
        args={"batch_id": batch_id},
    ).first()
    if row is None:
        raise ValueError(f"No bronze audit row for taxi_trips in batch {batch_id}")
    return row["w"]


def build_fact_trips(spark, batch_id: str) -> DataFrame:
    """One row per trip: every Silver row changed since this batch's W_old.

    Not filtered on _batch_id: if an earlier batch failed after Silver (e.g. in Gold),
    the watermark did not move, so the retry batch re-reads the same window. Silver's
    MERGE then skips those rows (same version), and they keep the failed batch's
    _batch_id, so a _batch_id filter would never send them to Gold. Filtering on the
    window start catches them; the MERGE version guard below keeps it idempotent.
    """
    pay_names = F.create_map(*[F.lit(x) for kv in PAYMENT_TYPES.items() for x in kv])
    w_old = batch_window_start(spark, batch_id)
    trips = spark.table(f"{SILVER}.taxi_trips")
    if w_old is not None:
        trips = trips.filter(F.col("source_updated_at") > F.lit(w_old).cast("timestamp"))
    duration_s = F.unix_timestamp("dropoff_datetime") - F.unix_timestamp("pickup_datetime")

    return trips.select(
        "trip_id",
        date_key("pickup_datetime").alias("pickup_date_key"),   # -> dim_date
        "pu_location_id",                                       # -> dim_zone
        "do_location_id",                                       # -> dim_zone
        "vendor_id",
        "ratecode_id",
        "payment_type",
        F.coalesce(pay_names[F.col("payment_type")], F.lit("Other")).alias("payment_type_name"),
        "pickup_datetime",
        "dropoff_datetime",
        F.round(duration_s / 60, 2).alias("duration_min"),
        "passenger_count",
        "trip_distance",
        *MONEY_COLS,
        # Refunds / disputes: kept so revenue nets out (see DQ rule negative_total)
        (F.col("total_amount") < 0).alias("is_reversal"),
        "source_updated_at",
        "_batch_id",
        F.current_timestamp().alias("_gold_loaded_at"),
    )


def load_fact_trips(spark, batch_id: str) -> dict:
    """MERGE this batch's trips into gold.fact_trips (insert new, update only if newer)."""
    df = build_fact_trips(spark, batch_id)
    rows_read = df.count()
    m = merge_into(spark, df, f"{GOLD}.fact_trips", "trip_id", "source_updated_at")
    return {"rows_read": rows_read,
            "rows_written": m["inserted"] + m["updated"],
            "detail": f"inserted={m['inserted']:,}, updated={m['updated']:,}"}


# --- Summaries (NYC-24, NYC-25) ---------------------------------------------------
# Rebuilt in full from gold.fact_trips every run: the fact is small enough, and a full
# rebuild is always consistent with the fact, even when an update moves a trip to
# another date or zone. At larger scale, recompute only the affected dates with
# replaceWhere (see the walkthrough).
#
# Counting conventions, shared by both summaries:
# - trips      = rows that are not reversals (a refund row is not a new trip)
# - reversals  = rows with total_amount < 0
# - net_revenue = SUM(total_amount) over ALL rows, so refunds offset their charges
# - averages of distance / duration use trips only

def _trip_metrics() -> list:
    """Aggregations shared by the summary tables (see conventions above)."""
    trip, rev = ~F.col("is_reversal"), F.col("is_reversal")
    return [
        F.count(F.when(trip, 1)).alias("trips"),
        F.count(F.when(rev, 1)).alias("reversals"),
        F.sum("total_amount").alias("net_revenue"),
        F.coalesce(F.sum(F.when(rev, F.col("total_amount"))), F.lit(0)).alias("reversal_amount"),
        F.sum("tip_amount").alias("tips"),
    ]


def build_daily_trip_summary(spark) -> DataFrame:
    """One row per NYC business date (pickup date) with volume and revenue."""
    trip = ~F.col("is_reversal")
    daily = (spark.table(f"{GOLD}.fact_trips")
             .groupBy(F.col("pickup_date_key").alias("date_key"))
             .agg(*_trip_metrics(),
                  F.sum(F.when(trip, F.col("passenger_count"))).alias("passengers"),
                  F.round(F.avg(F.when(trip, F.col("trip_distance"))), 2).alias("avg_distance_mi"),
                  F.round(F.avg(F.when(trip, F.col("duration_min"))), 2).alias("avg_duration_min")))
    dates = spark.table(f"{GOLD}.dim_date").select("date_key", "date", "day_name", "is_weekend")
    return (daily.join(dates, "date_key", "left")
            .withColumn("avg_revenue_per_trip",
                        F.round(F.col("net_revenue") / F.nullif(F.col("trips"), F.lit(0)), 2))
            .select("date_key", "date", "day_name", "is_weekend",
                    "trips", "reversals", "passengers", "avg_distance_mi", "avg_duration_min",
                    "net_revenue", "reversal_amount", "tips", "avg_revenue_per_trip"))


def build_zone_revenue(spark) -> DataFrame:
    """One row per month x pickup zone, with revenue rank and share within the month."""
    by_zone = (spark.table(f"{GOLD}.fact_trips")
               .withColumn("month_key", F.floor(F.col("pickup_date_key") / 100).cast("int"))
               .groupBy("month_key", "pu_location_id")
               .agg(*_trip_metrics()))
    zones = (spark.table(f"{GOLD}.dim_zone")
             .select(F.col("location_id").alias("pu_location_id"),
                     "borough", "zone", "service_zone", "is_unknown"))
    month = Window.partitionBy("month_key")
    return (by_zone.join(zones, "pu_location_id", "left")
            .withColumn("avg_revenue_per_trip",
                        F.round(F.col("net_revenue") / F.nullif(F.col("trips"), F.lit(0)), 2))
            .withColumn("revenue_share",
                        F.round(F.col("net_revenue") / F.sum("net_revenue").over(month), 6))
            .withColumn("revenue_rank",
                        F.dense_rank().over(month.orderBy(F.desc("net_revenue"))))
            .select("month_key", "pu_location_id", "borough", "zone", "service_zone",
                    "is_unknown", "trips", "reversals", "net_revenue", "reversal_amount",
                    "tips", "avg_revenue_per_trip", "revenue_share", "revenue_rank"))


def overwrite_gold(df: DataFrame, target: str) -> int:
    """Replace a Gold table atomically. overwriteSchema lets the table change while developing."""
    (df.write.format("delta").mode("overwrite")
       .option("overwriteSchema", "true").saveAsTable(target))
    return df.sparkSession.table(target).count()
