"""Data quality rules applied in Silver.

A rule is a Spark SQL expression that is TRUE when a row is BAD.
- reject: the row goes to the quarantine table instead of Silver
- warn:   the row goes to Silver and is counted in pipeline_runs.rows_warned

Rules are defined per table (silver column names). The thresholds are set from
the source profiling notebook (analysis/01_source_profiling) in NYC-19.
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


# Filled in NYC-19 from the profiling findings. Empty = every row passes.
RULES: dict[str, list[Rule]] = {
    "taxi_trips": [],
    "taxi_zones": [],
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
    rejects = [r for r in rules if r.level == REJECT]
    warns = [r for r in rules if r.level == WARN]

    checked = (df.withColumn("_dq_failed_rules", _names_where(rejects))
                 .withColumn("_dq_warnings", _names_where(warns)))

    is_rejected = F.size("_dq_failed_rules") > 0
    passed = checked.filter(~is_rejected).drop("_dq_failed_rules")
    rejected = checked.filter(is_rejected).drop("_dq_warnings")
    return passed, rejected