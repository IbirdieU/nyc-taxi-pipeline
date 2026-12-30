# NYC Taxi Incremental Pipeline

[![tests](https://github.com/IbirdieU/nyc-taxi-pipeline/actions/workflows/tests.yml/badge.svg)](https://github.com/IbirdieU/nyc-taxi-pipeline/actions/workflows/tests.yml)

Incremental Medallion pipeline: Azure SQL → Databricks (Delta Lake) with watermark,
MERGE, data quality, and audit logging, using NYC TLC Yellow Taxi data.

> **Status:** Work in progress — Bronze, Silver (with data quality) and Gold dimensions / fact
> are built and tested; summaries, orchestration and end-to-end test runs are next.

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
| `analysis/` | Source profiling used to set the data quality rules |
| `tests/` | Unit tests (pytest, local Spark) |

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

## Unit tests

`tests/` runs the pipeline logic on small in-memory DataFrames with a local SparkSession
(no Databricks, no Azure SQL): data quality rules, Silver standardise / dedup / MERGE,
Gold builders (including a regression test for the fact watermark window), the extract
query, audit checks and the watermark commit rules.

```bash
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements-dev.txt                  # needs Java 17 or 21 (not 23+)
pytest                                               # 41 passed, 1 skipped
NYC_TAXI_TEST_DELTA=1 pytest                         # also runs the Delta MERGE test
```

The Delta test is skipped by default because Delta Lake downloads its jars from Maven
on first use. GitHub Actions (`.github/workflows/tests.yml`) runs all tests, Delta included,
on every push and pull request.

## Environments and test data

This project runs in a **single development environment**: one Azure SQL database
(free offer) and one Unity Catalog catalog (`nyc_taxi`) in Databricks Free Edition.

The scripts in `source_sql/simulation/` change source data **on purpose** to test the
pipeline end to end:

| Script | What it changes | Effect on Gold |
| --- | --- | --- |
| `01_update_trips.sql` | +1.00 tip on 1,000 card trips | ~+1,000 USD |
| `02_insert_bad_rows.sql` | 5 synthetic rows: 3 rejected, 2 warned | 2 extra trips, -6.50 USD |

Every simulated change is logged in `dbo.simulation_log` (`sim_run`, `change_type`,
`trip_id`), so test rows can be identified in every layer. Together with the 10% sample,
this means Gold figures demonstrate pipeline correctness, not real business totals.

**In a production setup:**
- Unit tests run on in-memory DataFrames (no database).
- End-to-end tests with synthetic data run in a separate dev / staging environment
  (its own source database and catalog); production holds real data only.
- The same code is promoted between environments by CI/CD, changing only configuration
  (catalog name, secrets), e.g. Databricks Asset Bundle targets.

## Known limitations

- **Hard deletes are not captured.** Extraction is driven by `updated_at`, and a deleted
  row has no `updated_at` to read, so a row deleted in the source stays in Silver and
  Gold. Options: soft deletes in the source (`is_deleted` moves `updated_at`), SQL Server
  Change Tracking / CDC, or a periodic key reconciliation between source and Silver.
- **Single environment.** The catalog name is a constant in `src/nyc_taxi/config.py`;
  it should come from configuration so the same code can target dev and prod.
- **Warnings are counted, not stored per row.** `pipeline_runs.rows_warned` counts rows
  that broke at least one warn rule; the rule names are not kept in Silver.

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