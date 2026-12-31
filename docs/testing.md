# Testing

How the pipeline is tested: unit tests on local Spark, end-to-end runs on Databricks with simulated source changes, and how this would be split across environments in production. The results of the end-to-end runs are in the [README](../README.md#results).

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

## End-to-end test scenarios

| Scenario | How it was run | What was checked |
| --- | --- | --- |
| First full load | Job run with the watermark at `1900-01-01` | Bronze = Silver + quarantine; fact = Silver; reconciliation diff 0 |
| New month + updates + bad rows | Seed February, run both simulation scripts, then the Job | `analysis/02_verify_simulation.py`: 13 checks on the logged test rows |
| Re-run the same batch | Run the Silver, Gold and commit notebooks again with the same `batch_id` | 0 inserted / 0 updated; quarantine unchanged; commit "no change" |
| No source changes | Job run right after a committed run | `W_old = W_new`, 0 trips read |
| Failure and recovery | Make `fact_trips` append-only so the Gold `MERGE` fails, run, undo, run again | Watermark unchanged after the failure; the next run updates the 1,000 rows and commits |
| Change Tracking (exploration) | `source_sql/explore/01_change_tracking_walkthrough.sql` and `analysis/03_change_tracking_explore.py` | How SQL Server Change Tracking reports inserts, updates and deletes, read through the pipeline's own connection. Not used by the pipeline yet |
