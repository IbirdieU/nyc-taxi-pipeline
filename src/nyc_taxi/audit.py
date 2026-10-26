"""Audit log in control.pipeline_runs: one row per batch x table x layer.

Uses parameterised SQL (:name markers), so error messages with quotes or
newlines cannot break the statement (a bug in the Banking Project).
"""
from __future__ import annotations

from datetime import datetime
from typing import Optional

from .config import CONTROL

RUNS = f"{CONTROL}.pipeline_runs"
MAX_ERROR_CHARS = 4000


def start_run(spark, batch_id: str, table_name: str, layer: str,
              watermark_from: Optional[datetime] = None,
              watermark_to: Optional[datetime] = None) -> None:
    """Insert a RUNNING row. Re-running the same batch/table/layer replaces the old row."""
    key = {"batch_id": batch_id, "table_name": table_name, "layer": layer}
    spark.sql(
        f"DELETE FROM {RUNS} WHERE batch_id = :batch_id AND table_name = :table_name AND layer = :layer",
        args=key,
    )
    spark.sql(
        f"""
        INSERT INTO {RUNS} (batch_id, table_name, layer, status, watermark_from, watermark_to, start_time)
        VALUES (:batch_id, :table_name, :layer, 'RUNNING',
                CAST(:wm_from AS TIMESTAMP), CAST(:wm_to AS TIMESTAMP), current_timestamp())
        """,
        args={**key,
              "wm_from": watermark_from.isoformat() if watermark_from else None,
              "wm_to": watermark_to.isoformat() if watermark_to else None},
    )


def end_run(spark, batch_id: str, table_name: str, layer: str, status: str,
            rows_read: Optional[int] = None, rows_written: Optional[int] = None,
            rows_rejected: Optional[int] = None, rows_warned: Optional[int] = None,
            error_message: Optional[str] = None) -> None:
    """Close the row opened by start_run with SUCCESS or FAILED and the row counts."""
    if status not in ("SUCCESS", "FAILED"):
        raise ValueError(f"status must be SUCCESS or FAILED, got {status!r}")
    spark.sql(
        f"""
        UPDATE {RUNS}
        SET status        = :status,
            rows_read     = CAST(:rows_read     AS BIGINT),
            rows_written  = CAST(:rows_written  AS BIGINT),
            rows_rejected = CAST(:rows_rejected AS BIGINT),
            rows_warned   = CAST(:rows_warned   AS BIGINT),
            error_message = :error_message,
            end_time      = current_timestamp()
        WHERE batch_id = :batch_id AND table_name = :table_name AND layer = :layer
        """,
        args={
            "batch_id": batch_id, "table_name": table_name, "layer": layer, "status": status,
            "rows_read": rows_read, "rows_written": rows_written,
            "rows_rejected": rows_rejected, "rows_warned": rows_warned,
            "error_message": error_message[:MAX_ERROR_CHARS] if error_message else None,
        },
    )