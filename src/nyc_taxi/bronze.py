"""Source -> Bronze: bounded extract from Azure SQL, append to Delta with batch metadata."""
from __future__ import annotations

from typing import Optional

from pyspark.sql import DataFrame, functions as F

from .config import TableConfig
from .source import source_name


def extract_query(cfg: TableConfig, w_old: Optional[str], w_new: Optional[str]) -> str:
    """SQL Server query for one table and one batch window.

    Incremental: W_old < watermark <= W_new (exclusive / inclusive), so consecutive
    batches neither overlap nor leave gaps. FULL: the whole table.
    Watermarks are ISO-8601 strings (UTC), which SQL Server parses unambiguously.
    """
    if not cfg.is_incremental:
        return f"SELECT * FROM {source_name(cfg)}"
    if w_old is None or w_new is None:
        raise ValueError(f"{cfg.table_name}: incremental extract needs w_old and w_new")
    col = f"[{cfg.watermark_column}]"
    return (
        f"SELECT * FROM {source_name(cfg)} "
        f"WHERE {col} > CAST('{w_old}' AS DATETIME2(6)) "
        f"AND {col} <= CAST('{w_new}' AS DATETIME2(6))"
    )


def add_metadata(df: DataFrame, batch_id: str, cfg: TableConfig) -> DataFrame:
    """Lineage columns: which batch loaded the row, when, and from which source table."""
    return (df.withColumn("_batch_id", F.lit(batch_id))
              .withColumn("_ingested_at", F.current_timestamp())
              .withColumn("_source_table", F.lit(f"{cfg.source_schema}.{cfg.source_table}")))


def write_bronze(spark, df: DataFrame, table_fqn: str, batch_id: str) -> int:
    """Append one batch to an append-only bronze table and return its row count.

    Retry-safe: rows already written by the same batch_id (e.g. a failed attempt)
    are deleted first, so re-running a batch never duplicates it in bronze.
    """
    if spark.catalog.tableExists(table_fqn):
        spark.sql(f"DELETE FROM {table_fqn} WHERE _batch_id = :batch_id",
                  args={"batch_id": batch_id})

    df.write.format("delta").mode("append").saveAsTable(table_fqn)

    return spark.table(table_fqn).filter(F.col("_batch_id") == batch_id).count()