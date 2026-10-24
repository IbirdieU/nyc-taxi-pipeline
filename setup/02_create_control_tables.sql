-- Databricks notebook source
-- MAGIC %md
-- MAGIC # NYC-9: Control tables
-- MAGIC
-- MAGIC | Table | Purpose |
-- MAGIC | --- | --- |
-- MAGIC | `control.table_config` | What to load and how (one row per source table) |
-- MAGIC | `control.table_watermarks` | Last successfully committed watermark per table |
-- MAGIC | `control.pipeline_runs` | Audit log: one row per batch x table x layer |
-- MAGIC
-- MAGIC Idempotent: safe to re-run. Config rows are upserted; existing watermarks are **never** reset.
-- MAGIC All timestamps are UTC (Azure SQL `SYSDATETIME()` is UTC).

-- COMMAND ----------

USE CATALOG nyc_taxi;
USE SCHEMA control;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## table_config

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS table_config (
  table_name        STRING    NOT NULL COMMENT 'Logical name, used as key everywhere (e.g. taxi_trips)',
  source_schema     STRING    NOT NULL COMMENT 'Schema in Azure SQL (dbo)',
  source_table      STRING    NOT NULL COMMENT 'Table in Azure SQL',
  load_type         STRING    NOT NULL COMMENT 'FULL = reload everything; MERGE = incremental by watermark + upsert by primary key',
  primary_key       STRING    NOT NULL COMMENT 'Business key: MERGE / dedup key for incremental tables, uniqueness check for all',
  watermark_column  STRING             COMMENT 'Column used for incremental extract; NULL for FULL loads',
  bronze_table      STRING    NOT NULL COMMENT 'Target bronze table (schema.table)',
  silver_table      STRING    NOT NULL COMMENT 'Target silver table (schema.table)',
  active            BOOLEAN   NOT NULL COMMENT 'Inactive tables are skipped by the job',
  updated_at        TIMESTAMP NOT NULL COMMENT 'Last change to this config row'
)
COMMENT 'What the pipeline loads and how. One row per source table.';

-- COMMAND ----------

-- Bring tables created by an older version of this notebook up to date
-- (CREATE TABLE IF NOT EXISTS does not change an existing table). Safe to re-run.
ALTER TABLE table_config ALTER COLUMN primary_key SET NOT NULL;
ALTER TABLE table_config ALTER COLUMN primary_key
  COMMENT 'Business key: MERGE / dedup key for incremental tables, uniqueness check for all';

-- COMMAND ----------

-- Upsert config (re-running updates settings, never duplicates rows)
MERGE INTO table_config AS t
USING (
  SELECT * FROM VALUES
    ('taxi_trips', 'dbo', 'taxi_trips', 'MERGE', 'trip_id', 'updated_at',
     'bronze.taxi_trips', 'silver.taxi_trips', true),
    ('taxi_zones', 'dbo', 'taxi_zones', 'FULL',  'LocationID', NULL,
     'bronze.taxi_zones', 'silver.taxi_zones', true)
  AS s(table_name, source_schema, source_table, load_type, primary_key, watermark_column,
       bronze_table, silver_table, active)
) AS s
ON t.table_name = s.table_name
WHEN MATCHED THEN UPDATE SET
  source_schema    = s.source_schema,
  source_table     = s.source_table,
  load_type        = s.load_type,
  primary_key      = s.primary_key,
  watermark_column = s.watermark_column,
  bronze_table     = s.bronze_table,
  silver_table     = s.silver_table,
  active           = s.active,
  updated_at       = current_timestamp()
WHEN NOT MATCHED THEN INSERT (
  table_name, source_schema, source_table, load_type, primary_key, watermark_column,
  bronze_table, silver_table, active, updated_at
) VALUES (
  s.table_name, s.source_schema, s.source_table, s.load_type, s.primary_key, s.watermark_column,
  s.bronze_table, s.silver_table, s.active, current_timestamp()
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## table_watermarks

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS table_watermarks (
  table_name      STRING    NOT NULL COMMENT 'Matches table_config.table_name',
  last_watermark  TIMESTAMP NOT NULL COMMENT 'Highest source updated_at fully loaded and validated (UTC)',
  last_batch_id   STRING             COMMENT 'Batch that committed this watermark; NULL before the first run',
  updated_at      TIMESTAMP NOT NULL COMMENT 'When the watermark was last committed'
)
COMMENT 'Incremental progress. Written ONLY by validate_and_commit after a batch passes reconciliation.';

-- COMMAND ----------

-- Initialise watermarks for incremental tables only.
-- WHEN NOT MATCHED only: re-running this notebook must never move a watermark back to 1900.
MERGE INTO table_watermarks AS t
USING (
  SELECT table_name FROM table_config
  WHERE load_type = 'MERGE' AND watermark_column IS NOT NULL
) AS s
ON t.table_name = s.table_name
WHEN NOT MATCHED THEN INSERT (table_name, last_watermark, last_batch_id, updated_at)
VALUES (s.table_name, TIMESTAMP'1900-01-01 00:00:00', NULL, current_timestamp());

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## pipeline_runs

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS pipeline_runs (
  batch_id        STRING    NOT NULL COMMENT 'Shared by all tasks of one job run',
  table_name      STRING    NOT NULL,
  layer           STRING    NOT NULL COMMENT 'bronze | silver | gold | commit',
  status          STRING    NOT NULL COMMENT 'RUNNING | SUCCESS | FAILED',
  rows_read       BIGINT,
  rows_written    BIGINT,
  rows_rejected   BIGINT             COMMENT 'Rows sent to quarantine (silver)',
  rows_warned     BIGINT             COMMENT 'Rows that passed with a warning rule (silver)',
  watermark_from  TIMESTAMP          COMMENT 'W_old used by this batch (exclusive)',
  watermark_to    TIMESTAMP          COMMENT 'W_new used by this batch (inclusive)',
  error_message   STRING,
  start_time      TIMESTAMP NOT NULL,
  end_time        TIMESTAMP
)
COMMENT 'Audit log: one row per batch x table x layer.';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Verify

-- COMMAND ----------

SELECT table_name, load_type, primary_key, watermark_column, bronze_table, silver_table, active
FROM table_config
ORDER BY table_name;

-- COMMAND ----------

SELECT * FROM table_watermarks;
-- Expected: one row, taxi_trips @ 1900-01-01 (taxi_zones is FULL, no watermark)

-- COMMAND ----------

SHOW TABLES IN nyc_taxi.control;
-- Expected: pipeline_runs, table_config, table_watermarks