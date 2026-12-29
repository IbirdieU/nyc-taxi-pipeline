"""Data quality rules (src/nyc_taxi/quality.py)."""
from __future__ import annotations

from datetime import datetime, timedelta
from decimal import Decimal

import pytest

from nyc_taxi.quality import RULES, REJECT, WARN, Rule, apply_rules
from tests.factories import PICKUP, trip, trips_df

TRIP_RULES = RULES["taxi_trips"]


def split(spark, rows, rules=TRIP_RULES):
    passed, rejected = apply_rules(trips_df(spark, rows), rules)
    return ({r["trip_id"]: r["_dq_warnings"] for r in passed.collect()},
            {r["trip_id"]: r["_dq_failed_rules"] for r in rejected.collect()})


def test_clean_trip_passes_without_warnings(spark):
    passed, rejected = split(spark, [trip()])
    assert passed == {1: []}
    assert rejected == {}


@pytest.mark.parametrize("overrides, rule", [
    ({"pickup_datetime": None}, "pickup_null"),
    ({"dropoff_datetime": PICKUP - timedelta(minutes=20)}, "dropoff_before_pickup"),
    ({"pickup_datetime": datetime(2002, 12, 31), "dropoff_datetime": datetime(2002, 12, 31, 0, 10)},
     "pickup_out_of_range"),
    ({"pickup_datetime": datetime(2052, 2, 10), "dropoff_datetime": datetime(2052, 2, 10, 0, 10)},
     "pickup_out_of_range"),
    ({"pu_location_id": 999}, "invalid_location_id"),
    ({"do_location_id": 0}, "invalid_location_id"),
])
def test_reject_rules(spark, overrides, rule):
    passed, rejected = split(spark, [trip(**overrides)])
    assert passed == {}
    assert rule in rejected[1]


@pytest.mark.parametrize("overrides, rule", [
    ({"total_amount": Decimal("-11.00"), "fare_amount": Decimal("-12.50")}, "negative_total"),
    ({"fare_amount": Decimal("-10.00"), "total_amount": Decimal("12.00")}, "fare_total_sign_mismatch"),
    ({"trip_distance": Decimal("0.00")}, "zero_distance"),
    ({"trip_distance": Decimal("150.00")}, "distance_over_100mi"),
    ({"dropoff_datetime": PICKUP}, "zero_duration"),
    ({"dropoff_datetime": PICKUP + timedelta(hours=30)}, "duration_over_24h"),
    ({"passenger_count": 0}, "passenger_out_of_range"),
    ({"passenger_count": 9}, "passenger_out_of_range"),
    ({"pu_location_id": 264}, "unknown_zone"),
    ({"ratecode_id": 99}, "ratecode_unknown"),
    ({"vendor_id": 5}, "unknown_vendor"),
    ({"ratecode_id": None}, "unexpected_null_non_flex"),
])
def test_warn_rules_keep_the_row(spark, overrides, rule):
    passed, rejected = split(spark, [trip(**overrides)])
    assert rejected == {}
    assert rule in passed[1]


def test_pickup_up_to_one_day_after_insert_is_tolerated(spark):
    """+1 day tolerance for clock skew between the meter and the source system."""
    created = datetime(2025, 2, 10, 1, 5)
    meter_fast = trip(pickup_datetime=datetime(2025, 2, 10, 4, 0),
                      dropoff_datetime=datetime(2025, 2, 10, 4, 15), source_created_at=created)
    passed, rejected = split(spark, [meter_fast])
    assert rejected == {}


def test_flex_fare_nulls_are_not_flagged(spark):
    flex = trip(payment_type=0, passenger_count=None, ratecode_id=None, store_and_fwd_flag=None,
                congestion_surcharge=None, airport_fee=None,
                fare_amount=Decimal("-10.00"), total_amount=Decimal("12.00"))
    passed, rejected = split(spark, [flex])
    assert rejected == {}
    assert "unexpected_null_non_flex" not in passed[1]
    assert passed[1] == ["fare_total_sign_mismatch"]   # the only expected warning


def test_simulated_bad_rows_give_three_rejects_and_two_warnings(spark):
    """Mirrors source_sql/simulation/02_insert_bad_rows.sql."""
    rows = [
        trip(trip_id=1, payment_type=2, fare_amount=Decimal("-12.50"), total_amount=Decimal("-11.00")),
        trip(trip_id=2, dropoff_datetime=PICKUP - timedelta(minutes=20)),
        trip(trip_id=3, pickup_datetime=None),
        trip(trip_id=4, pu_location_id=999),
        trip(trip_id=5, trip_distance=Decimal("0.00"), dropoff_datetime=PICKUP + timedelta(minutes=3)),
    ]
    passed, rejected = split(spark, rows)
    assert rejected == {2: ["dropoff_before_pickup"], 3: ["pickup_null"], 4: ["invalid_location_id"]}
    assert passed == {1: ["negative_total"], 5: ["zero_distance"]}


def test_null_expression_counts_as_passed(spark):
    """passenger_count = 0 is NULL when passenger_count is NULL: not a hit."""
    rule = Rule("zero_passengers", "passenger_count = 0", WARN)
    passed, _ = split(spark, [trip(passenger_count=None)], [rule])
    assert passed == {1: []}


def test_no_rules_means_every_row_passes(spark):
    passed, rejected = split(spark, [trip(trip_id=1), trip(trip_id=2)], [])
    assert passed == {1: [], 2: []}
    assert rejected == {}


def test_unknown_level_is_refused(spark):
    with pytest.raises(ValueError, match="Unknown rule level"):
        apply_rules(trips_df(spark, [trip()]), [Rule("typo", "trip_id > 0", "rejct")])


def test_rule_names_are_unique():
    names = [r.name for r in TRIP_RULES]
    assert len(names) == len(set(names))
    assert {r.level for r in TRIP_RULES} <= {REJECT, WARN}
