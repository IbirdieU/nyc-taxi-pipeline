"""Access to the Azure SQL source through the Databricks `sqlserver` data source.

Serverless compute blocks writes through generic `jdbc`; we use `sqlserver`
for reads and writes so there is one way to connect everywhere.
"""
from __future__ import annotations

import json
from datetime import datetime
from typing import Optional

from .config import TableConfig


def load_connection(dbutils, scope: str, key: str) -> dict:
    """Read the Azure SQL connection JSON from a secret scope."""
    return json.loads(dbutils.secrets.get(scope, key))


def sql_options(conn: dict) -> dict:
    return {k: conn[k] for k in ("host", "port", "database", "user", "password")}


def read_query(spark, conn: dict, query: str):
    """Run a SELECT against Azure SQL and return a Spark DataFrame."""
    return (spark.read.format("sqlserver")
                 .options(**sql_options(conn))
                 .option("query", query)
                 .load())


def source_name(cfg: TableConfig) -> str:
    return f"[{cfg.source_schema}].[{cfg.source_table}]"


def get_max_watermark(spark, conn: dict, cfg: TableConfig) -> Optional[datetime]:
    """MAX(watermark_column) in the source table, or None if the table is empty."""
    query = f"SELECT MAX([{cfg.watermark_column}]) AS w FROM {source_name(cfg)}"
    return read_query(spark, conn, query).first()["w"]