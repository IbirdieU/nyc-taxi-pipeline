"""Silver -> Gold: dimensions and facts for reporting.

Gold tables are built from Silver only (never from Bronze or the source).
Trip times are NYC local time, so dates in Gold are NYC business dates.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, functions as F

from .config import CATALOG
from .quality import UNKNOWN_ZONE_IDS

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


def overwrite_gold(df: DataFrame, target: str) -> int:
    """Replace a Gold table atomically. overwriteSchema lets the table change while developing."""
    (df.write.format("delta").mode("overwrite")
       .option("overwriteSchema", "true").saveAsTable(target))
    return df.sparkSession.table(target).count()
