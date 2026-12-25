"""Bronze -> Silver: standardise columns and types, deduplicate, MERGE or overwrite."""
from __future__ import annotations

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, Window, functions as F

# Per table: (bronze column, silver column, silver type). Column order = silver order.
# Silver uses snake_case; source system timestamps are kept as source_created_at /
# source_updated_at so they are not confused with pipeline timestamps.
SCHEMAS: dict[str, list[tuple[str, str, str]]] = {
    "taxi_trips": [
        ("trip_id",               "trip_id",               "bigint"),
        ("VendorID",              "vendor_id",             "int"),
        ("tpep_pickup_datetime",  "pickup_datetime",       "timestamp"),   # NYC local time
        ("tpep_dropoff_datetime", "dropoff_datetime",      "timestamp"),   # NYC local time
        ("passenger_count",       "passenger_count",       "int"),
        ("trip_distance",         "trip_distance",         "decimal(10,2)"),
        ("RatecodeID",            "ratecode_id",           "int"),
        ("store_and_fwd_flag",    "store_and_fwd_flag",    "string"),      # char(1) in bronze
        ("PULocationID",          "pu_location_id",        "int"),
        ("DOLocationID",          "do_location_id",        "int"),
        ("payment_type",          "payment_type",          "int"),
        ("fare_amount",           "fare_amount",           "decimal(10,2)"),
        ("extra",                 "extra",                 "decimal(10,2)"),
        ("mta_tax",               "mta_tax",               "decimal(10,2)"),
        ("tip_amount",            "tip_amount",            "decimal(10,2)"),
        ("tolls_amount",          "tolls_amount",          "decimal(10,2)"),
        ("improvement_surcharge", "improvement_surcharge", "decimal(10,2)"),
        ("total_amount",          "total_amount",          "decimal(10,2)"),
        ("congestion_surcharge",  "congestion_surcharge",  "decimal(10,2)"),
        ("Airport_fee",           "airport_fee",           "decimal(10,2)"),
        ("cbd_congestion_fee",    "cbd_congestion_fee",    "decimal(10,2)"),
        ("created_at",            "source_created_at",     "timestamp"),   # UTC
        ("updated_at",            "source_updated_at",     "timestamp"),   # UTC, watermark
    ],
    "taxi_zones": [
        ("LocationID",   "location_id",  "int"),
        ("Borough",      "borough",      "string"),
        ("Zone",         "zone",         "string"),
        ("service_zone", "service_zone", "string"),
    ],
}

LINEAGE = ["_batch_id", "_ingested_at"]


def silver_name(table_name: str, bronze_col: str) -> str:
    """Silver column name for a bronze column (used to translate primary_key)."""
    for src, dst, _ in SCHEMAS[table_name]:
        if src == bronze_col:
            return dst
    raise KeyError(f"{table_name}: no silver mapping for column '{bronze_col}'")


def standardise(df: DataFrame, table_name: str) -> DataFrame:
    """Rename to snake_case, cast to silver types, keep lineage columns."""
    cols = [F.col(src).cast(typ).alias(dst) for src, dst, typ in SCHEMAS[table_name]]
    return df.select(*cols, *LINEAGE)


def dedup_latest(df: DataFrame, key: str, order_col: str) -> DataFrame:
    """Keep one row per key: the latest order_col, then the latest ingestion."""
    w = Window.partitionBy(key).orderBy(F.col(order_col).desc_nulls_last(),
                                        F.col("_ingested_at").desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def assert_unique(df: DataFrame, key: str, table_name: str) -> None:
    dupes = df.groupBy(key).count().filter("count > 1").limit(5).collect()
    if dupes:
        raise ValueError(f"{table_name}: duplicate {key} values, e.g. {[r[key] for r in dupes]}")


def merge_into(spark, df: DataFrame, target: str, key: str, version_col: str) -> dict:
    """Upsert into target: insert new keys; update only when the source version is newer.

    Creates the table on the first run. Returns inserted / updated row counts.
    """
    if not spark.catalog.tableExists(target):
        df.write.format("delta").saveAsTable(target)
        return {"inserted": spark.table(target).count(), "updated": 0}

    (DeltaTable.forName(spark, target).alias("t")
        .merge(df.alias("s"), f"t.{key} = s.{key}")
        .whenMatchedUpdateAll(condition=f"s.{version_col} > t.{version_col}")
        .whenNotMatchedInsertAll()
        .execute())

    metrics = (spark.sql(f"DESCRIBE HISTORY {target} LIMIT 1")
                    .select("operationMetrics").first()[0])
    return {"inserted": int(metrics.get("numTargetRowsInserted", 0)),
            "updated": int(metrics.get("numTargetRowsUpdated", 0))}


def overwrite(df: DataFrame, target: str) -> int:
    """Replace the whole table atomically (FULL load). Readers never see it empty."""
    df.write.format("delta").mode("overwrite").saveAsTable(target)
    return df.count()


def append_quarantine(spark, df: DataFrame, target: str, batch_id: str) -> int:
    """Append rejected rows with the time they were quarantined.

    Rows already quarantined for this batch are deleted first, so re-running the
    same batch replaces them instead of duplicating them (same idea as Bronze).
    """
    if spark.catalog.tableExists(target):
        spark.sql(f"DELETE FROM {target} WHERE _batch_id = :batch_id", args={"batch_id": batch_id})
    n = df.count()
    if n:
        (df.withColumn("_quarantined_at", F.current_timestamp())
           .write.format("delta").mode("append").saveAsTable(target))
    return n