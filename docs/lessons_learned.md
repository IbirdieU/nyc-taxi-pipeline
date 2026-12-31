# Lessons learned

What went wrong or turned out differently than planned while building the pipeline, how it was fixed, and what I would do next time. Short versions are in the [README](../README.md#lessons-learned).

## A retry could not see rows from the failed run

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
Databricks (see *Results* in the [README](../README.md#results)).

Lesson: in an incremental pipeline, select data by the window the watermark protects, not by
which run happened to write it.

## A timestamp shifted by 7 hours outside the cluster

The window start was read with `.first()` into a Python `datetime`, turned into a string and
cast back in Spark. Python converted the value with the machine's local time zone, so on a
UTC+7 laptop the window moved by 7 hours. It went unnoticed on Databricks, which runs in UTC.
The unit tests found it.

**Fix:** cast the timestamp to a string inside Spark SQL (`CAST(watermark_from AS STRING)`), so
the value never passes through Python's time zone handling. The Spark session and the tests
also use UTC.

## Every write must be idempotent, not only the MERGE

Re-running Silver for the same batch doubled the quarantine rows because quarantine was a plain
append. Every append-style write (bronze, quarantine, audit) now deletes rows with the same
`_batch_id` first. Retries rely on this.

## Seeding the source: measure the write path before choosing a tool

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
