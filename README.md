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
[Dashboard](#dashboard) · [How to run](#how-to-run) · [Tests](#tests) ·
[Known limitations](#known-limitations) · [Lessons learned](#lessons-learned)

**Docs:** [Data catalog](docs/data_catalog.md) · [Testing](docs/testing.md) ·
[Lessons learned (full)](docs/lessons_learned.md)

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

Gold is a star schema: one fact table, two dimensions, and two summaries aggregated from the fact.
Columns, keys and counting rules for every table are in the **[data catalog](docs/data_catalog.md)**.

![Gold star schema](docs/diagrams/gold_star_schema.png)

Lines join the exact columns: crow's foot = many, double bar = exactly one, circle = optional (zero). Drawn with Graphviz from `docs/diagrams/make_diagrams.py`.

TLC records a refund or correction as a second row with negative amounts. These rows are kept
(`is_reversal = true`) so net revenue is correct, but they are not counted as trips.

## Data quality

Rules come from profiling the source (`analysis/01_source_profiling.py`) and live in
`src/nyc_taxi/quality.py`.

| Level | Count | Effect | Examples |
| --- | --- | --- | --- |
| REJECT | 4 | Row goes to quarantine with the names of the rules it failed | dropoff before pickup, pickup out of range, invalid zone id |
| WARN | 11 | Row is kept and counted in `rows_warned` | negative total, zero distance, trip over 24 h, unknown vendor |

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
the same window and caught up.

![Pipeline health page](docs/dashboard/pipeline_health.png)

## Tech stack
Azure SQL Database (free offer) · Databricks Free Edition (serverless) · Unity Catalog ·
Delta Lake · PySpark · Spark SQL · Databricks SDK · pytest · GitHub Actions

## Repository structure
| Path | Purpose |
| --- | --- |
| `source_sql/ddl/` | Source tables in Azure SQL, plus `simulation_log` |
| `source_sql/simulation/` | Scripts that change source data on purpose (updates, bad rows) |
| `source_sql/explore/` | Change Tracking walkthrough (exploration, not used by the pipeline) |
| `source_sql/tests/` | Source table tests |
| `setup/` | One-time Databricks setup, run in order (`00`–`05`); `99` resets dev data |
| `pipeline/` | The five notebooks run by the Job |
| `src/nyc_taxi/` | Pipeline logic: config, source, bronze, quality, silver, gold, validate, watermark, audit |
| `analysis/` | Source profiling (basis for DQ rules), simulation checks, Change Tracking exploration |
| `tests/` | Unit tests (pytest, local Spark) |
| `docs/` | Data catalog, schema diagrams (Graphviz), testing, full lessons learned, dashboard screenshots and PDF |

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

## Tests

Unit tests run the pipeline logic on small in-memory DataFrames with a local SparkSession
(no Databricks, no Azure SQL). GitHub Actions runs all of them, including a Delta `MERGE` test,
on every push.

```bash
pip install -r requirements-dev.txt   # Java 17 or 21, Python 3.11
pytest                                # 41 passed, 1 skipped (Delta test)
NYC_TAXI_TEST_DELTA=1 pytest          # all 42, as in CI
```

End-to-end runs use scripts that change the source on purpose (1,000 updated trips, 5 bad rows),
each change logged in `dbo.simulation_log`. Details, scenarios and how this would be split across
dev and prod: **[docs/testing.md](docs/testing.md)**.

## Known limitations

- **Hard deletes are not captured.** A deleted source row has no `updated_at` to read, so it
  stays in Silver and Gold. Fixes: soft deletes, SQL Server Change Tracking or CDC, or a periodic
  key reconciliation. Change Tracking has been explored (`source_sql/explore/`), not adopted yet.
- **Single environment.** The catalog name is a constant in `src/nyc_taxi/config.py`; it should
  come from configuration so the same code can target dev and prod.
- **Warnings are counted, not stored per row.** The names of warn rules are not kept in Silver.
- **The audit log keeps the latest attempt of each batch.** The idempotency re-run of Test Run 2
  replaced its audit rows, so that batch shows `0` merged.
- **Summaries are fully rebuilt each run.** Cheap at this size; at scale, rebuild only the dates
  and months touched by the batch.

## Lessons learned

Full write-ups with code and numbers: **[docs/lessons_learned.md](docs/lessons_learned.md)**.

- **Select by the watermark window, not by batch id.** Gold first picked rows written by the
  current batch, so after a failed run, retries could never repair Gold and the pipeline would
  stay stuck. Found while planning the failure test; fixed and covered by a regression test.
- **Keep timestamps inside Spark.** Passing the window start through a Python `datetime` shifted
  it by 7 hours on a UTC+7 laptop. Unit tests caught it; Databricks, running in UTC, never would.
- **Every write must be idempotent, not only the `MERGE`.** A plain append doubled the quarantine
  on a re-run; every append now deletes rows of the same batch first.
- **Measure the load path before choosing a tool.** Seeding Azure SQL from Databricks ran at
  ~150 rows/s (cross-cloud latency), against ~18,000 rows/s for the pipeline's reads.

## Data source
[NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page),
Yellow Taxi, 2025. Rows are a 10% random sample per month (fixed seed).
