"""Shared pytest fixtures: one local SparkSession for the whole test run.

The session runs in UTC, like the pipeline. Test rows use UTC-aware datetimes
(tests/factories.ts), so results do not depend on the machine's time zone.

PySpark 4.0 runs on Java 17 or 21. Newer Java versions (23+) fail to start Spark.

Delta Lake needs extra jars that are downloaded from Maven on first use. Tests that
write Delta tables are marked `delta` and only run when NYC_TAXI_TEST_DELTA=1
(for example in CI); every other test needs plain Spark only.
"""
from __future__ import annotations

import os
import sys

import pytest

# Spark starts Python workers with this interpreter. Without it, Windows looks for
# "python3", which usually does not exist there.
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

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
               # print a Python traceback if a Python worker crashes
               .config("spark.python.worker.faulthandler.enabled", "true")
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
