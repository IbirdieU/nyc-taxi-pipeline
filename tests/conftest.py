"""Shared pytest fixtures: one local SparkSession for the whole test run.

The session runs in UTC (both the JVM and Python), like the pipeline, so timestamps
built from naive Python datetimes mean the same thing everywhere.

Delta Lake needs extra jars that are downloaded from Maven on first use. Tests that
write Delta tables are marked `delta` and only run when NYC_TAXI_TEST_DELTA=1
(for example in CI); every other test needs plain Spark only.
"""
from __future__ import annotations

import os
import time

import pytest

os.environ["TZ"] = "UTC"
if hasattr(time, "tzset"):          # not available on Windows
    time.tzset()

DELTA_ENABLED = os.environ.get("NYC_TAXI_TEST_DELTA") == "1"


def pytest_collection_modifyitems(config, items):
    if DELTA_ENABLED:
        return
    skip = pytest.mark.skip(reason="Delta tests disabled (set NYC_TAXI_TEST_DELTA=1)")
    for item in items:
        if "delta" in item.keywords:
            item.add_marker(skip)


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    from pyspark.sql import SparkSession

    builder = (SparkSession.builder
               .master("local[1]")
               .appName("nyc-taxi-tests")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", "1")
               .config("spark.ui.enabled", "false")
               .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse"))))
    if DELTA_ENABLED:
        from delta import configure_spark_with_delta_pip
        builder = configure_spark_with_delta_pip(
            builder
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog",
                    "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
    session = builder.getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()
