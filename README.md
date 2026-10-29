# NYC Taxi Incremental Pipeline

Incremental Medallion pipeline: Azure SQL → Databricks (Delta Lake) with watermark,
MERGE, data quality, and audit logging, using NYC TLC Yellow Taxi data.

> **Status:** Work in progress — source system seeded; ingestion pipeline in development.

## Architecture
TODO: diagram

## Tech stack
Azure SQL Database (free offer) · Databricks Free Edition (serverless) · Delta Lake ·
PySpark · Spark SQL · Unity Catalog

## Repository structure
| Path | Purpose |
| --- | --- |
| `source_sql/ddl/` | Source tables in Azure SQL |
| `source_sql/simulation/` | Scripts that simulate inserts / updates in the source |
| `source_sql/tests/` | Source table tests |
| `setup/` | One-time Databricks setup notebooks (run in order) |
| `pipeline/` | Pipeline notebooks run by the Databricks Job |
| `src/nyc_taxi/` | Reusable pipeline logic |
| `tests/` | Unit tests |

## Setup
1. Create an Azure SQL Database (free offer, auto-pause) and allow Databricks in the firewall.
2. Run `source_sql/ddl/01_create_tables.sql` against the database.
3. In Databricks, run the notebooks in `setup/` in order.
4. TODO: run the pipeline job.

## Data
NYC TLC Yellow Taxi trip records (2025). The source database is seeded with a 10% random
sample of each month (~350k trips/month, fixed seed) — see *Lessons learned* for why.

## Results
TODO

## Lessons learned

### Seeding the source: measure the write path before choosing a tool

The source database is seeded from a Databricks notebook (`setup/03_seed_source.py`):
the files were already in a Unity Catalog volume, Spark could sample and cast types in
one place, and the notebook reuses the pipeline's secret-scope connection.

The write path turned out to be the bottleneck:

| Step | Rows | Time | Throughput |
| --- | --- | --- | --- |
| Seed write, Databricks → Azure SQL (Jan 2025, 10% sample) | 347,501 | 38 min 54 s | ~150 rows/s |
| Pipeline read, Azure SQL → Bronze (same rows) | 347,501 | 19 s | ~18,300 rows/s |

- Databricks Free Edition runs on AWS and the database is on Azure, so every write batch
  pays cross-cloud round-trip latency.
- Serverless compute blocks writes through the generic `jdbc` data source, so the seed
  uses the built-in `sqlserver` connector, which does not accept the bulk-copy option.
- Doubling write parallelism (4 → 8 concurrent tasks) gave only ~1.4x, while database CPU
  stayed at 1–2%: the limit was latency, not the database.
- The pipeline itself only reads from the source, so it was not affected. The source is
  seeded with a 10% sample per month to keep seeding time reasonable.

**What I would do instead:** the seed stands in for the application that writes trips in
a real system, so it is not part of the pipeline. For a one-time bulk load I would use a
path that stays inside one cloud and uses bulk loading:

| Option | Trade-off |
| --- | --- |
| Blob Storage + `BULK INSERT` / `OPENROWSET` | Fastest and closest to production practice; needs a storage account and credentials |
| `bcp` from CSV | Bulk protocol without extra Azure services; needs a Parquet → CSV step and careful date / NULL formats |
| Local Python with `pyodbc` `fast_executemany` | Simple and scriptable; depends on the local network and an ODBC driver |

Lesson: test the load path on a small sample (e.g. 1%) and measure throughput before
committing to a tool.