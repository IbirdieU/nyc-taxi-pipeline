"""Silver transformations (src/nyc_taxi/silver.py)."""
from __future__ import annotations

from datetime import datetime
from decimal import Decimal

import pytest

from nyc_taxi.silver import (SCHEMAS, assert_unique, dedup_latest, merge_into,
                             silver_name, standardise)
from tests.factories import trip, trips_df


def test_silver_name_translates_source_columns():
    assert silver_name("taxi_trips", "PULocationID") == "pu_location_id"
    assert silver_name("taxi_zones", "LocationID") == "location_id"
    with pytest.raises(KeyError):
        silver_name("taxi_trips", "no_such_column")


def test_standardise_renames_casts_and_keeps_lineage(spark):
    bronze_cols = [src for src, _, _ in SCHEMAS["taxi_zones"]]
    bronze = spark.createDataFrame(
        [("161", "Manhattan", "Midtown Center", "Yellow Zone", "b1", datetime(2026, 1, 1), "extra")],
        bronze_cols + ["_batch_id", "_ingested_at", "unexpected_column"])
    out = standardise(bronze, "taxi_zones")
    assert out.columns == ["location_id", "borough", "zone", "service_zone", "_batch_id", "_ingested_at"]
    assert dict(out.dtypes)["location_id"] == "int"
    assert out.first()["location_id"] == 161


def test_dedup_keeps_latest_version_then_latest_ingestion(spark):
    rows = [
        trip(trip_id=1, source_updated_at=datetime(2026, 1, 1), total_amount=Decimal("10.00")),
        trip(trip_id=1, source_updated_at=datetime(2026, 1, 2), total_amount=Decimal("11.00")),
        trip(trip_id=2, source_updated_at=datetime(2026, 1, 1), _ingested_at=datetime(2026, 1, 5),
             total_amount=Decimal("20.00")),
        trip(trip_id=2, source_updated_at=datetime(2026, 1, 1), _ingested_at=datetime(2026, 1, 6),
             total_amount=Decimal("21.00")),
    ]
    out = {r["trip_id"]: r["total_amount"] for r in
           dedup_latest(trips_df(spark, rows), "trip_id", "source_updated_at").collect()}
    assert out == {1: Decimal("11.00"), 2: Decimal("21.00")}


def test_assert_unique(spark):
    assert_unique(trips_df(spark, [trip(trip_id=1), trip(trip_id=2)]), "trip_id", "taxi_trips")
    with pytest.raises(ValueError, match="duplicate trip_id"):
        assert_unique(trips_df(spark, [trip(trip_id=1), trip(trip_id=1)]), "trip_id", "taxi_trips")


@pytest.mark.delta
def test_merge_into_inserts_updates_only_newer_and_is_idempotent(spark):
    target = "merge_test_trips"
    spark.sql(f"DROP TABLE IF EXISTS {target}")
    v1, v2 = datetime(2026, 1, 1), datetime(2026, 1, 2)

    first = trips_df(spark, [trip(trip_id=1, source_updated_at=v1), trip(trip_id=2, source_updated_at=v1)])
    assert merge_into(spark, first, target, "trip_id", "source_updated_at") == {"inserted": 2, "updated": 0}

    batch = trips_df(spark, [
        trip(trip_id=1, source_updated_at=v2, total_amount=Decimal("21.00")),   # newer: update
        trip(trip_id=2, source_updated_at=v1, total_amount=Decimal("99.00")),   # same version: skip
        trip(trip_id=3, source_updated_at=v1),                                  # new key: insert
    ])
    assert merge_into(spark, batch, target, "trip_id", "source_updated_at") == {"inserted": 1, "updated": 1}
    amounts = {r["trip_id"]: r["total_amount"] for r in spark.table(target).collect()}
    assert amounts == {1: Decimal("21.00"), 2: Decimal("20.00"), 3: Decimal("20.00")}

    # same batch again: nothing changes
    assert merge_into(spark, batch, target, "trip_id", "source_updated_at") == {"inserted": 0, "updated": 0}
