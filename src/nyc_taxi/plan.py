"""Batch planning: which tables to load and which watermark window to use.

Used by init_batch (job task 1). Downstream tasks receive the plan through task
values; when a task is run on its own (interactive debugging), it can call
build_plan() itself instead.
"""
from __future__ import annotations

import uuid
from datetime import datetime, timezone

from .config import load_table_configs
from .source import get_max_watermark
from .watermark import get_last_watermark

INIT_TASK_KEY = "init_batch"   # task key of task 1 in the Databricks Job


def new_batch_id() -> str:
    """UTC timestamp + short random suffix, e.g. 20261027_103712_a1b2c3."""
    return datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S") + "_" + uuid.uuid4().hex[:6]


def build_plan(spark, conn: dict) -> list[dict]:
    """One JSON-serialisable dict per active table, with w_old / w_new as ISO strings.

    Incremental tables: w_old = committed watermark, w_new = MAX(updated_at) in the
    source right now. FULL tables: both None.
    """
    configs = load_table_configs(spark)
    if not configs:
        raise ValueError("No active tables in control.table_config")

    plan = []
    for cfg in configs:
        item = {**cfg.to_dict(), "w_old": None, "w_new": None}
        if cfg.is_incremental:
            w_old = get_last_watermark(spark, cfg.table_name)
            w_new = get_max_watermark(spark, conn, cfg)
            if w_new is None:      # empty source table: nothing to load this batch
                w_new = w_old
            if w_new < w_old:      # source lost rows or clock moved back: stop, do not guess
                raise ValueError(
                    f"{cfg.table_name}: source MAX({cfg.watermark_column}) = {w_new} "
                    f"is older than committed watermark {w_old}"
                )
            item["w_old"] = w_old.isoformat()
            item["w_new"] = w_new.isoformat()
        plan.append(item)
    return plan