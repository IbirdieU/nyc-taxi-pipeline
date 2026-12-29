"""Gold builders (src/nyc_taxi/gold.py), using global temp views instead of catalog tables."""
from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal

import pytest

import nyc_taxi.gold as gold
from tests.factories import trip, trips_df


@pytest.fixture
def views(spark, monkeypatch):
    """Point gold.py at global temp views (global_temp.<name>) for this test."""
    monkeypatch.setattr(gold, "GOLD", "global_temp")
    monkeypatch.setattr(gold, "SILVER", "global_temp")
    monkeypatch.setattr(gold, "RUNS", "global_temp.pipeline_runs")
    return lambda df, name: df.createOrReplaceGlobalTempView(name)


def test_dim_date_covers_range_with_iso_weekdays(spark):
    dim = {r["date"]: r for r in gold.build_dim_date(spark).collect()}
    assert len(dim) == (date(2030, 12, 31) - date(2009, 1, 1)).days + 1
    wed, sun, mon = dim[date(2025, 1, 1)], dim[date(2025, 1, 5)], dim[date(2025, 1, 6)]
    assert (wed["date_key"], wed["day_of_week"], wed["day_name"], wed["is_weekend"]) == \
           (20250101, 3, "Wednesday", False)
    assert (sun["day_of_week"], sun["is_weekend"]) == (7, True)
    assert (mon["day_of_week"], mon["is_weekend"]) == (1, False)


def runs_df(spark, rows):
    return spark.createDataFrame(rows, "batch_id string, table_name string, layer string, "
                                       "watermark_from timestamp")


def test_fact_picks_rows_by_watermark_window_not_batch_id(spark, views):
    """Regression for the NYC-34 bug: rows merged by a failed batch F must reach Gold in retry R."""
    w_old = datetime(2026, 10, 22, 13, 20, 54)
    views(runs_df(spark, [("R", "taxi_trips", "bronze", w_old)]), "pipeline_runs")
    views(trips_df(spark, [
        trip(trip_id=1, source_updated_at=w_old, _batch_id="Run1"),                      # already loaded
        trip(trip_id=2, source_updated_at=datetime(2026, 12, 29, 1, 57), _batch_id="F"),  # left behind
        trip(trip_id=3, source_updated_at=datetime(2026, 12, 29, 1, 57), _batch_id="R"),
    ]), "taxi_trips")
    picked = sorted(r["trip_id"] for r in gold.build_fact_trips(spark, "R").collect())
    assert picked == [2, 3]


def test_fact_columns(spark, views):
    views(runs_df(spark, [("b1", "taxi_trips", "bronze", datetime(1900, 1, 1))]), "pipeline_runs")
    views(trips_df(spark, [
        trip(trip_id=1, pickup_datetime=datetime(2025, 1, 31, 23, 30),
             dropoff_datetime=datetime(2025, 2, 1, 0, 5), payment_type=4,
             total_amount=Decimal("-11.00")),
        trip(trip_id=2, payment_type=7),
    ]), "taxi_trips")
    rows = {r["trip_id"]: r for r in gold.build_fact_trips(spark, "b1").collect()}
    assert rows[1]["pickup_date_key"] == 20250131          # NYC business date of the pickup
    assert rows[1]["duration_min"] == 35.0
    assert rows[1]["payment_type_name"] == "Dispute"
    assert rows[1]["is_reversal"] is True
    assert rows[2]["payment_type_name"] == "Other"


def test_fact_without_bronze_audit_row_fails(spark, views):
    views(runs_df(spark, [("other", "taxi_trips", "bronze", datetime(1900, 1, 1))]), "pipeline_runs")
    with pytest.raises(ValueError, match="No bronze audit row"):
        gold.build_fact_trips(spark, "missing")


def fact_df(spark, rows):
    return spark.createDataFrame(rows, "trip_id bigint, pickup_date_key int, pu_location_id int, "
                                       "passenger_count int, trip_distance decimal(10,2), "
                                       "duration_min double, tip_amount decimal(10,2), "
                                       "total_amount decimal(10,2), is_reversal boolean")


def test_summaries_count_trips_without_reversals_and_net_revenue(spark, views):
    views(fact_df(spark, [
        (1, 20250105, 161, 1, Decimal("2"), 10.0, Decimal("3"), Decimal("20"), False),
        (2, 20250105, 161, None, Decimal("4"), 20.0, Decimal("0"), Decimal("30"), False),
        (3, 20250105, 132, 2, Decimal("1"), 5.0, Decimal("0"), Decimal("-30"), True),
        (4, 20250106, 132, 1, Decimal("17"), 40.0, Decimal("10"), Decimal("70"), False),
    ]), "fact_trips")
    views(gold.build_dim_date(spark), "dim_date")
    views(spark.createDataFrame([(161, "Manhattan", "Midtown Center", "Yellow Zone", False),
                                 (132, "Queens", "JFK Airport", "Airports", False)],
                                "location_id int, borough string, zone string, service_zone string, "
                                "is_unknown boolean"), "dim_zone")

    daily = {r["date_key"]: r for r in gold.build_daily_trip_summary(spark).collect()}
    d = daily[20250105]
    assert (d["trips"], d["reversals"], d["net_revenue"], d["reversal_amount"]) == \
           (2, 1, Decimal("20.00"), Decimal("-30.00"))
    assert d["passengers"] == 1                     # NULL passenger_count is not counted
    assert d["avg_distance_mi"] == Decimal("3.00")  # trips only
    assert daily[20250106]["reversal_amount"] == 0  # no reversals -> 0, not NULL

    zone = {r["pu_location_id"]: r for r in gold.build_zone_revenue(spark).collect()}
    assert zone[161]["revenue_rank"] == 1 and zone[132]["revenue_rank"] == 2
    assert sum(r["revenue_share"] for r in zone.values()) == pytest.approx(1.0)
    assert sum(r["trips"] + r["reversals"] for r in zone.values()) == 4
