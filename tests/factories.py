"""Small builders for test rows in the Silver trip schema."""
from __future__ import annotations

import re
from datetime import datetime, timedelta, timezone
from decimal import Decimal

TRIP_SCHEMA = (
    "trip_id bigint, vendor_id int, pickup_datetime timestamp, dropoff_datetime timestamp, "
    "passenger_count int, trip_distance decimal(10,2), ratecode_id int, store_and_fwd_flag string, "
    "pu_location_id int, do_location_id int, payment_type int, fare_amount decimal(10,2), "
    "extra decimal(10,2), mta_tax decimal(10,2), tip_amount decimal(10,2), tolls_amount decimal(10,2), "
    "improvement_surcharge decimal(10,2), total_amount decimal(10,2), "
    "congestion_surcharge decimal(10,2), airport_fee decimal(10,2), cbd_congestion_fee decimal(10,2), "
    "source_created_at timestamp, source_updated_at timestamp, _batch_id string, _ingested_at timestamp"
)
# Column names in schema order (decimal(10,2) contains a comma, so split on "name type" pairs)
TRIP_COLUMNS = re.findall(r"(\w+) (?:\w+)(?:\(\d+,\d+\))?(?:,|$)", TRIP_SCHEMA)

def ts(*args) -> datetime:
    """UTC-aware datetime. PySpark turns naive datetimes into timestamps with
    time.mktime (local time zone; fails before 1970 on Windows); aware ones are exact."""
    return datetime(*args, tzinfo=timezone.utc)


PICKUP = ts(2025, 2, 10, 10, 0)
CREATED = ts(2026, 10, 22, 12, 0)
ZERO = Decimal("0.00")


def trip(**overrides) -> dict:
    """A valid card trip that breaks no data quality rule; override any column."""
    row = {
        "trip_id": 1, "vendor_id": 2,
        "pickup_datetime": PICKUP, "dropoff_datetime": PICKUP + timedelta(minutes=15),
        "passenger_count": 1, "trip_distance": Decimal("2.50"), "ratecode_id": 1,
        "store_and_fwd_flag": "N", "pu_location_id": 161, "do_location_id": 236,
        "payment_type": 1, "fare_amount": Decimal("15.00"), "extra": ZERO,
        "mta_tax": Decimal("0.50"), "tip_amount": Decimal("3.00"), "tolls_amount": ZERO,
        "improvement_surcharge": Decimal("1.00"), "total_amount": Decimal("20.00"),
        "congestion_surcharge": Decimal("2.50"), "airport_fee": ZERO, "cbd_congestion_fee": ZERO,
        "source_created_at": CREATED, "source_updated_at": CREATED,
        "_batch_id": "b1", "_ingested_at": CREATED,
    }
    unknown = set(overrides) - set(row)
    if unknown:
        raise KeyError(f"Unknown trip columns: {unknown}")
    row.update(overrides)
    return row


def trips_df(spark, rows: list[dict]):
    return spark.createDataFrame([tuple(r[c] for c in TRIP_COLUMNS) for r in rows], TRIP_SCHEMA)
