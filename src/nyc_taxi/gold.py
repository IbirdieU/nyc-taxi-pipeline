"""Silver -> Gold: dimensions and facts for reporting.

Gold tables are built from Silver only (never from Bronze or the source).
Trip times are NYC local time, so dates in Gold are NYC business dates.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, functions as F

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


def build_fact_trips(spark, batch_id: str) -> DataFrame:
    """One row per trip. Only the Silver rows inserted or updated by this batch."""
    pay_names = F.create_map(*[F.lit(x) for kv in PAYMENT_TYPES.items() for x in kv])
    trips = spark.table(f"{SILVER}.taxi_trips").filter(F.col("_batch_id") == batch_id)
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


def overwrite_gold(df: DataFrame, target: str) -> int:
    """Replace a Gold table atomically. overwriteSchema lets the table change while developing."""
    (df.write.format("delta").mode("overwrite")
       .option("overwriteSchema", "true").saveAsTable(target))
    return df.sparkSession.table(target).count()
