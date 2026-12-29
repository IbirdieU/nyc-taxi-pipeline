"""Pure-Python pipeline logic: extract query, audit checks, watermark commit."""
from __future__ import annotations

from datetime import datetime

import pytest

import nyc_taxi.validate as validate
from nyc_taxi.bronze import extract_query
from nyc_taxi.config import TableConfig


def cfg(load_type="MERGE", watermark="updated_at", name="taxi_trips"):
    return TableConfig(table_name=name, source_schema="dbo", source_table=name, load_type=load_type,
                       primary_key="trip_id", watermark_column=watermark,
                       bronze_table=f"bronze.{name}", silver_table=f"silver.{name}")


def test_extract_query_uses_exclusive_lower_and_inclusive_upper_bound():
    q = extract_query(cfg(), "2026-10-22T13:20:54", "2026-12-29T01:57:59")
    assert "[updated_at] > CAST('2026-10-22T13:20:54' AS DATETIME2(6))" in q
    assert "[updated_at] <= CAST('2026-12-29T01:57:59' AS DATETIME2(6))" in q
    assert extract_query(cfg("FULL", None, "taxi_zones"), None, None) == "SELECT * FROM [dbo].[taxi_zones]"
    with pytest.raises(ValueError):
        extract_query(cfg(), None, "2026-12-29T01:57:59")


def ok_runs(configs):
    runs = {(c.table_name, layer): {"status": "SUCCESS"} for c in configs for layer in ("bronze", "silver")}
    runs.update({(t, "gold"): {"status": "SUCCESS"} for t in validate.GOLD_TABLES})
    return runs


def test_check_audit_passes_when_every_step_succeeded():
    configs = [cfg(), cfg("FULL", None, "taxi_zones")]
    assert all(c.passed for c in validate.check_audit(ok_runs(configs), configs))


def test_check_audit_reports_missing_and_failed_steps_but_ignores_commit_rows():
    configs = [cfg(), cfg("FULL", None, "taxi_zones")]
    runs = ok_runs(configs)
    del runs[("zone_revenue", "gold")]
    runs[("taxi_trips", "silver")] = {"status": "FAILED"}
    runs[("taxi_trips", "commit")] = {"status": "FAILED"}   # from an earlier attempt: ignored
    ran, succeeded = validate.check_audit(runs, configs)
    assert not ran.passed and "zone_revenue/gold" in ran.detail
    assert not succeeded.passed and succeeded.detail == "taxi_trips/silver=FAILED"


@pytest.fixture
def watermark_store(monkeypatch):
    store = {}
    monkeypatch.setattr(validate, "get_last_watermark", lambda spark, t: store[t])
    monkeypatch.setattr(validate, "commit_watermark", lambda spark, t, wm, b: store.__setitem__(t, wm))
    return store


W_OLD, W_NEW = datetime(2026, 10, 22, 13, 20, 54), datetime(2026, 12, 29, 1, 57, 59)
RUNS = {("taxi_trips", "bronze"): {"watermark_from": W_OLD, "watermark_to": W_NEW}}


def test_commit_moves_watermark_from_w_old_to_w_new(watermark_store):
    watermark_store["taxi_trips"] = W_OLD
    assert validate.commit_table(None, "b1", cfg(), RUNS) == f"{W_OLD} -> {W_NEW}"
    assert watermark_store["taxi_trips"] == W_NEW


def test_commit_again_is_a_no_op(watermark_store):
    watermark_store["taxi_trips"] = W_NEW
    assert "no change" in validate.commit_table(None, "b1", cfg(), RUNS)


def test_commit_refuses_when_another_batch_committed_in_between(watermark_store):
    watermark_store["taxi_trips"] = datetime(2026, 11, 1)
    with pytest.raises(ValueError, match="Another batch committed"):
        validate.commit_table(None, "b1", cfg(), RUNS)
