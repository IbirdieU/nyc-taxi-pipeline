# NYC Taxi Incremental Pipeline

[![tests](https://github.com/IbirdieU/nyc-taxi-pipeline/actions/workflows/tests.yml/badge.svg)](https://github.com/IbirdieU/nyc-taxi-pipeline/actions/workflows/tests.yml)

An incremental Medallion pipeline that moves NYC TLC Yellow Taxi trips from **Azure SQL**
into **Databricks (Delta Lake)**. Each run extracts only rows changed since the last
successful run (watermark), upserts them with `MERGE`, sends bad rows to quarantine, builds
a Gold star schema, and **moves the watermark only after every layer reconciles**.

**At a glance**

- 2 months loaded (~705k trips). Each incremental run takes 3–4 minutes end to end.
- A re-run of the same batch changes nothing: 0 inserted, 0 updated, no duplicate quarantine rows.
- A failed run leaves the watermark where it was. The next run picks up the missed rows.
- Silver, fact and summary tables are reconciled on row counts and money (diff = 0) before commit.
- 42 unit tests run on every push in GitHub Actions, including a Delta `MERGE` test.

## Contents
[Architecture](#architecture) · [How a run works](#how-a-run-works) ·
[Data model](#data-model) · [Data quality](#data-quality) ·
[Reliability](#reliability-idempotency-and-failure-handling) · [Results](#results) ·
[Dashboard](#dashboard) ·
[How to run](#how-to-run) · [Unit tests](#unit-tests) ·
[Environments and test data](#environments-and-test-data) ·
[Known limitations](#known-limitations) · [Lessons learned](#lessons-learned)

## Architecture

```mermaid
flowchart LR
  subgraph AZ["Azure SQL Database (source)"]
    T["dbo.taxi_trips<br/>updated_at, created_at"]
    Z["dbo.taxi_zones"]
  end

  subgraph DBX["Databricks · Unity Catalog nyc_taxi"]
    direction LR
    B["bronze<br/>append-only<br/>+ _batch_id, _ingested_at"]
    S["silver<br/>clean · dedup · MERGE"]
    Q["silver.*_quarantine<br/>rejected rows + rule names"]
    G["gold<br/>dim_zone · dim_date · fact_trips<br/>daily_trip_summary · zone_revenue"]
    C[("control<br/>table_config<br/>table_watermarks<br/>pipeline_runs")]
  end

  T -- "JDBC · W_old < updated_at <= W_new" --> B
  Z -- "full load" --> B
  B --> S --> G
  B -. "REJECT rules" .-> Q
  C -. "config + watermark" .-> B
  G -. "validate, then commit watermark" .-> C
```

**Job:** `nyc-taxi-incremental-pipeline`, defined in code with the Databricks SDK
(`setup/04_create_job.py`):

```
init_batch → source_to_bronze → bronze_to_silver → silver_to_gold → validate_and_commit
```

| Setting | Value | Why |
| --- | --- | --- |
| Compute | Serverless | Free Edition runs notebook tasks on serverless |
| `max_concurrent_runs` | 1, queue enabled | Two runs at once would read the same watermark and race to commit it |
| Retries | bronze 2, others 1 | Every task is idempotent, so a retry is safe |

## How a run works

1. **`init_batch`** creates a `batch_id` and, for each table, the window
   `W_old` (last committed watermark) and `W_new` (`MAX(updated_at)` in the source, captured
   **once**). These values are passed to later tasks as task values, so every task works on the
   same window even if the source changes during the run.
2. **`source_to_bronze`** reads `W_old < updated_at <= W_new` for incremental tables and the
   whole table for small lookups (`load_type = FULL`). It appends the rows with lineage columns.
3. **`bronze_to_silver`** renames columns to snake_case and casts types. It then applies the
   data quality rules, keeps the latest version per key, and runs a `MERGE` into Silver with a
   version guard (`source.source_updated_at > target.source_updated_at`). Rejected rows go to
   quarantine.
4. **`silver_to_gold`** rebuilds the dims, merges changed trips into `fact_trips` and rebuilds
   the summaries.
5. **`validate_and_commit`** runs reconciliation checks. If they all pass, it moves each
   watermark to `W_new`. If any check fails, the watermark stays at `W_old`, so the next run
   reads the same window again.

Every step writes a row to `control.pipeline_runs` (rows read, written, rejected and warned,
the window, status and error). Pipeline behaviour lives in `control.table_config`, so adding a
source table means adding a config row, not new code.

## Data model

| Layer | Tables | Write pattern |
| --- | --- | --- |
| Bronze | `taxi_trips`, `taxi_zones` | Append; rows of the same `_batch_id` are deleted first |
| Silver | `taxi_trips`, `taxi_zones`, `taxi_trips_quarantine` | `MERGE` with version guard (trips), overwrite (zones), delete + append (quarantine) |
| Gold | `dim_zone`, `dim_date`, `fact_trips` | Overwrite (dims), `MERGE` (fact) |
| Gold | `daily_trip_summary`, `zone_revenue` | Atomic overwrite from the fact table |

`fact_trips` adds `date_key`, `payment_type_name` and `is_reversal`. TLC records a refund or
correction as a second row with negative amounts. These rows are kept, so net revenue is
correct, but they are not counted as trips.

## Data quality

The rules are based on profiling the source (`analysis/01_source_profiling.py`) and live in
`src/nyc_taxi/quality.py`:

| Level | Count | Effect | Examples |
| --- | --- | --- | --- |
| REJECT | 4 | Row goes to quarantine with the names of the rules it failed | dropoff before pickup, pickup out of range, invalid zone id |
| WARN | 11 | Row is kept, counted in `rows_warned` | negative total, zero distance, trip over 24 h, unknown vendor |

Out-of-range pickups use `pickup > source_created_at + 1 day`: a trip cannot start after the
row was written, and the extra day allows for clock skew. Flex Fare trips (`payment_type = 0`)
leave 5 columns NULL by design (540,149 rows in the source), so NULLs are only flagged on
other payment types.

## Reliability: idempotency and failure handling

| Scenario | Mechanism | Tested result |
| --- | --- | --- |
| Re-run the same batch | Bronze, quarantine and audit delete rows of the same `_batch_id` first; `MERGE` version guard | 0 inserted / 0 updated; quarantine unchanged |
| Run with no source changes | `W_old = W_new` | 0 trips read; watermark unchanged |
| Task fails mid-run | Watermark is committed only in the last task | Watermark unchanged; the next run reprocesses the window |
| Retry after a failure | Fact rows are selected by the watermark window, not by `_batch_id` | 1,000 updates reached Gold on the retry |
| Overlapping runs | `max_concurrent_runs = 1` + queue; commit refuses if the watermark moved since `W_old` | Unit-tested |
| Manual / debug runs | `04_validate_and_commit` defaults to a dry run and refuses `debug_` batches | Watermark stayed at `1900-01-01` |

## Results

All numbers are from real runs on the Free Edition workspace.

| Run | What it tested | Result |
| --- | --- | --- |
| **Test Run 1** (4 min 21 s) | First full load, Jan 2025 | Bronze 347,501 → Silver 347,487 (14 rejected, 30,831 warned) → fact 347,487; daily 32 rows, zone 255 rows |
| **Test Run 2** (3 min 22 s) | Feb 2025 + 1,000 updated trips + 5 bad rows | Bronze 358,815; Silver `MERGE` **inserted 357,805 / updated 1,000**; 10 rejected; daily 60 rows, zone 505 rows |
| Simulation check | `analysis/02_verify_simulation.py` | **13/13** passed: updated trips have new amounts in Silver and Gold; bad rows are only in quarantine, with the expected rule |
| Idempotency | Re-run of Test Run 2's batch; run with no changes | 0 / 0, quarantine still 10, commit "no change"; 0 trips read |
| Failure | `fact_trips` made append-only so `silver_to_gold` fails | Watermark unchanged; after the fix, the next run updated 1,000 fact rows and committed |
| Validation | 18 checks before commit | Silver = fact = daily = zone on rows and net revenue (diff 0); keys unique; every fact row joins to `dim_zone` and `dim_date` |
| CI | GitHub Actions, every push | **42 passed** in ~41 s |

## Dashboard

An AI/BI dashboard on the Gold and control tables, defined in code (`setup/05_create_dashboard.py`)
and published from the same notebook. Full export: [`docs/dashboard/nyc_taxi_dashboard.pdf`](docs/dashboard/nyc_taxi_dashboard.pdf).

**Business:** trips, net revenue and revenue per trip; daily trends; top pickup zones; revenue by
payment type. JFK has fewer trips than Midtown Center but the highest revenue share (11%), because
an airport trip averages about $77 against about $23.

![Business page](docs/dashboard/business.png)

**Pipeline health:** committed and failed runs, the share of trips with a DQ warning, rows and
processing time per run, run history with the watermark window, rejected rows by rule, and the
current watermark. The FAILED run is the forced failure test; the run after it committed with
the same window and caught up. Processing time is the sum of the steps' own durations from the
audit log, so it leaves out task start-up: a run the Job reports as 3–4 minutes shows about
1–1.5 minutes here.

![Pipeline health page](docs/dashboard/pipeline_health.png)

## Tech stack
Azure SQL Database (free offer) · Databricks Free Edition (serverless) · Unity Catalog ·
Delta Lake · PySpark · Spark SQL · Databricks SDK · pytest · GitHub Actions

## Repository structure
| Path | Purpose |
| --- | --- |
| `source_sql/ddl/` | Source tables in Azure SQL, plus `simulation_log` |
| `source_sql/simulation/` | Scripts that change source data on purpose (updates, bad rows) |
| `source_sql/tests/` | Source table tests |
| `setup/` | One-time Databricks setup, run in order (`00`–`05`); `99` resets dev data |
| `pipeline/` | The five notebooks run by the Job |
| `src/nyc_taxi/` | Pipeline logic: config, source, bronze, quality, silver, gold, validate, watermark, audit |
| `analysis/` | Source profiling (basis for DQ rules) and simulation checks |
| `tests/` | Unit tests (pytest, local Spark) |
| `docs/dashboard/` | Dashboard screenshots and PDF export |

## How to run

**Prerequisites:** an Azure SQL Database, a Databricks workspace with Unity Catalog, and the
NYC TLC Yellow Taxi Parquet files and zone lookup in a Unity Catalog volume.

1. **Source.** Create the database (free offer, auto-pause), allow Databricks through the
   firewall, and run `source_sql/ddl/01_create_tables.sql` and `02_create_simulation_log.sql`.
2. **Repo.** Add this repository to Databricks as a Git folder.
3. **Setup notebooks**, in order:

   | Notebook | Does |
   | --- | --- |
   | `setup/00_create_catalog_schemas.sql` | Catalog `nyc_taxi` and schemas `control`, `bronze`, `silver`, `gold` |
   | `setup/01_setup_secret_scope.py` | Stores the Azure SQL connection in secret scope `nyc-taxi` (entered in widgets, never in code) |
   | `setup/02_create_control_tables.sql` | `table_config`, `table_watermarks` (start at `1900-01-01`), `pipeline_runs` |
   | `setup/03_seed_source.py` | Loads one month (widget `month`) as a 10% sample into Azure SQL |
   | `setup/04_create_job.py` | Creates or updates the Job (re-running updates it, no duplicates) |
   | `setup/05_create_dashboard.py` | Creates or updates the AI/BI dashboard and publishes it |

4. **Run the Job** `nyc-taxi-incremental-pipeline` from Workflows. Check
   `control.pipeline_runs` and `control.table_watermarks` afterwards.
5. **Incremental run.** Seed the next month or run a script from `source_sql/simulation/`
   against Azure SQL, then run the Job again. Only the changed rows are processed.
6. **Reset (dev only).** `setup/99_reset_pipeline_data.py` with `confirm = RESET`.
   `debug_only` removes debug batches; `full` also clears the audit log and watermarks.

## Unit tests

`tests/` runs the pipeline logic on small in-memory DataFrames with a local SparkSession
(no Databricks, no Azure SQL): data quality rules, Silver standardise / dedup / MERGE,
Gold builders (including a regression test for the fact watermark window), the extract
query, audit checks and the watermark commit rules.

```bash
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements-dev.txt                  # needs Java 17 or 21 (not 23+), Python 3.11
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
- **The audit log keeps the latest attempt of each batch.** Re-running a batch replaces its audit
  rows, so the idempotency re-run of Test Run 2 shows `0` merged for that batch. A separate
  append-only attempts table would keep every attempt.
- **Summaries are fully rebuilt each run.** This is cheap at this size; at larger scale they
  would be rebuilt only for the dates and months touched by the batch.

## Lessons learned

### A retry could not see rows from the failed run

`fact_trips` first selected its input with `_batch_id = <current batch>`. When a run failed
after Silver, Silver already held the new versions, stamped with the failed batch's id. On the
retry, the `MERGE` version guard correctly wrote nothing new to Silver (0 / 0), so the fact
filter found no rows. Reconciliation caught the mismatch and refused to commit, but every later
run hit the same gap, so the watermark would have stayed stuck until someone fixed it by hand. I
found this while planning the failure test, by tracing what a retry would do.

**Fix:** select fact input by the same window as the extract,
`source_updated_at > W_old`, where `W_old` is read from the bronze audit row of the batch.
The window only moves on commit, so a retry always covers the rows of the failed run.
`test_fact_picks_rows_by_watermark_window_not_batch_id` fails on the old code and passes on the
new one. With the fix in place, the forced failure and the recovery run were then run on
Databricks (see *Results*).

Lesson: in an incremental pipeline, select data by the window the watermark protects, not by
which run happened to write it.

### A timestamp shifted by 7 hours outside the cluster

The window start was read with `.first()` into a Python `datetime`, turned into a string and
cast back in Spark. Python converted the value with the machine's local time zone, so on a
UTC+7 laptop the window moved by 7 hours. It went unnoticed on Databricks, which runs in UTC.
The unit tests found it.

**Fix:** cast the timestamp to a string inside Spark SQL (`CAST(watermark_from AS STRING)`), so
the value never passes through Python's time zone handling. The Spark session and the tests
also use UTC.

### Every write must be idempotent, not only the MERGE

Re-running Silver for the same batch doubled the quarantine rows because quarantine was a plain
append. Every append-style write (bronze, quarantine, audit) now deletes rows with the same
`_batch_id` first. Retries rely on this.

### Seeding the source: measure the write path before choosing a tool

The source database is seeded from a Databricks notebook (`setup/03_seed_source.py`):
the files were already in a Unity Catalog volume, Spark could sample and cast types in
one place, and the notebook reuses the pipeline's secret-scope connection.

The write path turned out to be the bottleneck:

| Step | Rows | Time | Throughput |
| --- | --- | --- | --- |
| Seed write, Databricks → Azure SQL (Jan 2025, 10% sample) | 347,501 | 38 min 54 s | ~150 rows/s |
| Seed write (Feb 2025, 10% sample) | 357,810 | 52 min | ~115 rows/s |
| Pipeline read, Azure SQL → Bronze (Jan rows) | 347,501 | 19 s | ~18,300 rows/s |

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

## Data source
[NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page),
Yellow Taxi, 2025. Rows are a 10% random sample per month (fixed seed).
