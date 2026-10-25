"""Read and commit watermarks in control.table_watermarks (UTC timestamps)."""
from __future__ import annotations

from datetime import datetime

from .config import CONTROL

WATERMARKS = f"{CONTROL}.table_watermarks"


def get_last_watermark(spark, table_name: str) -> datetime:
    """Last committed watermark (W_old). Fails loudly if the table was never initialised."""
    row = (spark.table(WATERMARKS)
                .filter(f"table_name = '{table_name}'")
                .select("last_watermark")
                .first())
    if row is None:
        raise ValueError(
            f"No watermark row for '{table_name}'. Run setup/02_create_control_tables first."
        )
    return row["last_watermark"]


def commit_watermark(spark, table_name: str, new_watermark: datetime, batch_id: str) -> None:
    """Move the watermark forward. Call ONLY after the batch passed validation (NYC-28).

    Refuses to move the watermark backwards.
    """
    current = get_last_watermark(spark, table_name)
    if new_watermark < current:
        raise ValueError(
            f"Refusing to move watermark for '{table_name}' backwards: {current} -> {new_watermark}"
        )
    spark.sql(
        f"""
        UPDATE {WATERMARKS}
        SET last_watermark = CAST(:wm AS TIMESTAMP),
            last_batch_id  = :batch_id,
            updated_at     = current_timestamp()
        WHERE table_name = :table_name
        """,
        args={"wm": new_watermark.isoformat(), "batch_id": batch_id, "table_name": table_name},
    )