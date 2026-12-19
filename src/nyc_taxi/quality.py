"""Data quality rules applied in Silver.

A rule is a Spark SQL expression that is TRUE when a row is BAD.
- reject: the row goes to the quarantine table instead of Silver
- warn:   the row goes to Silver and is counted in pipeline_runs.rows_warned

Rules are defined per table and use Silver column names. Levels and thresholds
come from the source profiling notebook (analysis/01_source_profiling):

- Reject only rows that are physically impossible or cannot be joined downstream.
- Warn on rows that look odd but have a business explanation, e.g. negative
  totals are refunds / disputes and must stay so revenue nets out correctly.
"""
from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame, functions as F

REJECT, WARN = "reject", "warn"


@dataclass(frozen=True)
class Rule:
    name: str
    bad_when: str      # Spark SQL expression, TRUE = row breaks the rule
    level: str         # reject | warn


# Valid TLC zone ids. Rules are row-level, so a range check replaces a join
# with taxi_zones. Update if TLC adds zones.
MIN_ZONE_ID, MAX_ZONE_ID = 1, 265
UNKNOWN_ZONE_IDS = (264, 265)        # TLC codes for "Unknown" / "Outside of NYC"
KNOWN_VENDOR_IDS = (1, 2, 6, 7)
FLEX_FARE = 0                        # payment_type for upfront (app-agreed) fares
# Columns that Flex Fare trips leave null because there is no meter reading.
FLEX_NULL_COLUMNS = ("passenger_count", "ratecode_id", "store_and_fwd_flag",
                     "congestion_surcharge", "airport_fee")


def _in(values: tuple) -> str:
    return ", ".join(str(v) for v in values)


TRIP_RULES: list[Rule] = [
    # --- reject -----------------------------------------------------------
    Rule("pickup_null",
         "pickup_datetime IS NULL OR dropoff_datetime IS NULL",
         REJECT),
    Rule("dropoff_before_pickup",
         "dropoff_datetime < pickup_datetime",
         REJECT),
    # Impossible times, whatever batch the row arrives in. A batch mixes new, updated
    # and late trips from any month, so there is no "wrong month" rule.
    # - before 2009: TLC yellow taxi data starts in 2009 (catches meter resets)
    # - after the row was inserted at the source: a trip cannot happen after it
    #   was recorded (catches wrong years). The +1 day is a tolerance for clock
    #   skew between the meter and the source system, not a timezone fix: NYC
    #   local time is behind UTC, so normal trips never reach this bound.
    Rule("pickup_out_of_range",
         "pickup_datetime < TIMESTAMP '2009-01-01' "
         "OR pickup_datetime > source_created_at + INTERVAL 1 DAY",
         REJECT),
    Rule("invalid_location_id",
         f"pu_location_id NOT BETWEEN {MIN_ZONE_ID} AND {MAX_ZONE_ID} "
         f"OR do_location_id NOT BETWEEN {MIN_ZONE_ID} AND {MAX_ZONE_ID}",
         REJECT),

    # --- warn -------------------------------------------------------------
    # Refunds / disputes: kept so they offset the original charge
    Rule("negative_total",
         "total_amount < 0",
         WARN),
    # Mostly Flex Fare (payment_type 0) from vendor 2: fare_amount is not
    # reliable there, total_amount is. Gold revenue uses total_amount.
    Rule("fare_total_sign_mismatch",
         "fare_amount < 0 AND total_amount >= 0",
         WARN),
    Rule("zero_distance",
         "trip_distance = 0",
         WARN),
    Rule("distance_over_100mi",
         "trip_distance > 100",
         WARN),
    Rule("zero_duration",
         "dropoff_datetime = pickup_datetime",
         WARN),
    Rule("duration_over_24h",
         "dropoff_datetime > pickup_datetime + INTERVAL 24 HOURS",
         WARN),
    Rule("passenger_out_of_range",
         "passenger_count = 0 OR passenger_count > 6",
         WARN),
    Rule("unknown_zone",
         f"pu_location_id IN ({_in(UNKNOWN_ZONE_IDS)}) "
         f"OR do_location_id IN ({_in(UNKNOWN_ZONE_IDS)})",
         WARN),
    Rule("ratecode_unknown",
         "ratecode_id = 99",
         WARN),
    Rule("unknown_vendor",
         f"vendor_id NOT IN ({_in(KNOWN_VENDOR_IDS)})",
         WARN),
    # Flex Fare has the FLEX_NULL_COLUMNS null by design: 540,149 rows in the January
    # 2025 profiling had all five null together, and every one was Flex Fare
    # (analysis/01_source_profiling, NYC-44). Any of them null on another payment type
    # means the source changed. All five are checked, so the rule does not rely on
    # them always being null together. Warn, not reject: the trip and its amounts
    # are still valid.
    Rule("unexpected_null_non_flex",
         f"payment_type <> {FLEX_FARE} AND ("
         + " OR ".join(f"{c} IS NULL" for c in FLEX_NULL_COLUMNS) + ")",
         WARN),
]

RULES: dict[str, list[Rule]] = {
    "taxi_trips": TRIP_RULES,
    "taxi_zones": [],          # small lookup table: uniqueness check in silver is enough
}


def _names_where(rules: list[Rule]):
    """Array column with the names of the rules a row breaks (nulls removed)."""
    if not rules:
        return F.array().cast("array<string>")
    flags = F.array(*[F.when(F.expr(r.bad_when), F.lit(r.name)) for r in rules])
    return F.filter(flags, lambda x: x.isNotNull())


def apply_rules(df: DataFrame, rules: list[Rule]) -> tuple[DataFrame, DataFrame]:
    """Split a DataFrame into (passed, rejected).

    passed   = rows breaking no reject rule; column _dq_warnings lists warn rules hit
    rejected = rows breaking at least one reject rule; column _dq_failed_rules lists them
    A rule expression that evaluates to NULL counts as passed.
    """
    unknown = {r.level for r in rules} - {REJECT, WARN}
    if unknown:
        raise ValueError(f"Unknown rule level(s): {unknown}")

    rejects = [r for r in rules if r.level == REJECT]
    warns = [r for r in rules if r.level == WARN]

    checked = (df.withColumn("_dq_failed_rules", _names_where(rejects))
                 .withColumn("_dq_warnings", _names_where(warns)))

    is_rejected = F.size("_dq_failed_rules") > 0
    passed = checked.filter(~is_rejected).drop("_dq_failed_rules")
    rejected = checked.filter(is_rejected).drop("_dq_warnings")
    return passed, rejected
