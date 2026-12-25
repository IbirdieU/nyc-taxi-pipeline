"""Batch validation and watermark commit (job task 5, NYC-28).

The watermark is the pipeline's promise that every row up to it has been loaded
correctly. It is moved only after this module confirms that:
1. every step of the batch ran and succeeded (audit table),
2. row counts agree between layers for this batch (Bronze -> Silver -> quarantine),
3. the end state reconciles (Silver = Gold fact = Gold summaries; keys unique;
   every fact row joins to the dimensions).
If any check fails, nothing is committed and the next run re-reads the same window.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Optional

from pyspark.sql import functions as F

from .audit import RUNS
from .config import CATALOG, TableConfig, fq
from .silver import silver_name
from .watermark import commit_watermark, get_last_watermark

SILVER = f"{CATALOG}.silver"
GOLD = f"{CATALOG}.gold"

# Gold steps that must have run for a batch (same names as STEPS in 03_silver_to_gold)
GOLD_TABLES = ("dim_zone", "dim_date", "fact_trips", "daily_trip_summary", "zone_revenue")
PIPELINE_LAYERS = ("bronze", "silver")


def _n(v) -> str:
    """Format a count for check details; NULL when the value is missing."""
    return "NULL" if v is None else f"{v:,}"


@dataclass(frozen=True)
class Check:
    name: str
    passed: bool
    detail: str


def load_runs(spark, batch_id: str) -> dict:
    """Audit rows of this batch, keyed by (table_name, layer)."""
    rows = spark.table(RUNS).filter(F.col("batch_id") == batch_id).collect()
    return {(r["table_name"], r["layer"]): r for r in rows}


# --- 1. Audit -------------------------------------------------------------------

def check_audit(runs: dict, configs: list[TableConfig]) -> list[Check]:
    expected = [(c.table_name, layer) for c in configs for layer in PIPELINE_LAYERS]
    expected += [(t, "gold") for t in GOLD_TABLES]
    missing = [f"{t}/{l}" for t, l in expected if (t, l) not in runs]
    not_ok = [f"{t}/{l}={r['status']}" for (t, l), r in runs.items()
              if l != "commit" and r["status"] != "SUCCESS"]
    return [
        Check("audit: every step ran", not missing,
              f"missing {missing}" if missing else f"{len(expected)} steps found"),
        Check("audit: every step succeeded", not not_ok,
              ", ".join(not_ok) if not_ok else "all SUCCESS"),
    ]


# --- 2. Per-table counts for this batch -----------------------------------------

def _batch_count(spark, table: str, batch_id: str) -> int:
    if not spark.catalog.tableExists(table):
        return 0
    return spark.table(table).filter(F.col("_batch_id") == batch_id).count()


def check_table(spark, batch_id: str, cfg: TableConfig, runs: dict) -> list[Check]:
    name = cfg.table_name
    bronze_run, silver_run = runs.get((name, "bronze")), runs.get((name, "silver"))
    if bronze_run is None or silver_run is None:
        return []                                   # already reported by check_audit

    bronze_n = _batch_count(spark, fq(cfg.bronze_table), batch_id)
    quarantine_n = _batch_count(spark, f"{fq(cfg.silver_table)}_quarantine", batch_id)
    rejected = silver_run["rows_rejected"] or 0

    silver = spark.table(fq(cfg.silver_table))
    key = silver_name(name, cfg.primary_key)
    dupes = silver.count() - silver.select(key).distinct().count()

    return [
        Check(f"{name}: bronze rows = bronze audit", bronze_n == bronze_run["rows_written"],
              f"table {_n(bronze_n)} / audit {_n(bronze_run['rows_written'])}"),
        Check(f"{name}: silver read every bronze row", silver_run["rows_read"] == bronze_n,
              f"silver read {_n(silver_run['rows_read'])} / bronze {_n(bronze_n)}"),
        Check(f"{name}: quarantine rows = silver rejected", quarantine_n == rejected,
              f"quarantine {_n(quarantine_n)} / audit {_n(rejected)}"),
        Check(f"{name}: silver key unique", dupes == 0, f"{_n(dupes)} duplicate {key}"),
    ]


# --- 3. End state: Silver -> Gold -------------------------------------------------

def _totals(spark, table: str, rows_expr: str = "COUNT(*)", amount_col: str = "total_amount"):
    return spark.sql(f"SELECT {rows_expr} AS n, SUM({amount_col}) AS amt FROM {table}").first()


def check_gold(spark) -> list[Check]:
    silver = _totals(spark, f"{SILVER}.taxi_trips")
    fact = _totals(spark, f"{GOLD}.fact_trips")
    daily = _totals(spark, f"{GOLD}.daily_trip_summary", "SUM(trips + reversals)", "net_revenue")
    zone = _totals(spark, f"{GOLD}.zone_revenue", "SUM(trips + reversals)", "net_revenue")

    fact_dupes = spark.sql(
        f"SELECT COUNT(*) - COUNT(DISTINCT trip_id) AS d FROM {GOLD}.fact_trips").first()["d"]
    orphans = spark.sql(f"""
        SELECT COUNT(*) AS n FROM {GOLD}.fact_trips f
        LEFT JOIN {GOLD}.dim_zone pu ON f.pu_location_id = pu.location_id
        LEFT JOIN {GOLD}.dim_zone dz ON f.do_location_id = dz.location_id
        LEFT JOIN {GOLD}.dim_date d  ON f.pickup_date_key = d.date_key
        WHERE pu.location_id IS NULL OR dz.location_id IS NULL OR d.date_key IS NULL
    """).first()["n"]

    def same(label, a, b):
        return [Check(f"{label}: rows", a["n"] == b["n"], f"{_n(a['n'])} / {_n(b['n'])}"),
                Check(f"{label}: total_amount", a["amt"] == b["amt"], f"{a['amt']} / {b['amt']}")]

    return (same("silver = fact", silver, fact)
            + same("fact = daily_trip_summary", fact, daily)
            + same("fact = zone_revenue", fact, zone)
            + [Check("fact: trip_id unique", fact_dupes == 0, f"{_n(fact_dupes)} duplicates"),
               Check("fact: joins to dim_zone and dim_date", orphans == 0, f"{_n(orphans)} orphan rows")])


def run_checks(spark, batch_id: str, configs: list[TableConfig]) -> list[Check]:
    runs = load_runs(spark, batch_id)
    checks = check_audit(runs, configs)
    for cfg in configs:
        checks += check_table(spark, batch_id, cfg, runs)
    checks += check_gold(spark)
    return checks


# --- Commit ---------------------------------------------------------------------

def batch_window(runs: dict, table_name: str) -> tuple[Optional[datetime], Optional[datetime]]:
    """(W_old, W_new) that this batch used, as recorded by source_to_bronze."""
    run = runs.get((table_name, "bronze"))
    if run is None:
        raise ValueError(f"{table_name}: no bronze audit row for this batch")
    return run["watermark_from"], run["watermark_to"]


def commit_table(spark, batch_id: str, cfg: TableConfig, runs: dict) -> str:
    """Move one table's watermark to this batch's W_new. Returns what happened.

    - current = W_old  -> commit W_new (normal case)
    - current = W_new  -> already committed (re-run of this task): nothing to do
    - anything else    -> another batch committed in between: refuse
    """
    w_old, w_new = batch_window(runs, cfg.table_name)
    current = get_last_watermark(spark, cfg.table_name)
    if current == w_new:
        return f"already at {w_new} (no change)"
    if current != w_old:
        raise ValueError(
            f"{cfg.table_name}: watermark is {current}, but this batch started from {w_old}. "
            "Another batch committed in between; re-run the pipeline instead of committing."
        )
    commit_watermark(spark, cfg.table_name, w_new, batch_id)
    return f"{w_old} -> {w_new}"
