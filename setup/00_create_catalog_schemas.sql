-- Databricks notebook source
-- MAGIC %md
-- MAGIC ## NYC-7: Create catalog, schemas, and landing volume.
-- MAGIC
-- MAGIC Idempotent: safe to run multiple times (IF NOT EXISTS).

-- COMMAND ----------

CREATE CATALOG IF NOT EXISTS nyc_taxi
 COMMENT 'NYC Taxi incremental Medallion pipeline (Azure SQL -> Databricks)';

-- COMMAND ----------

USE CATALOG nyc_taxi;

CREATE SCHEMA IF NOT EXISTS landing
  COMMENT 'Raw files received from NYC TLC (Parquet, CSV), before ingestion';

CREATE SCHEMA IF NOT EXISTS control
  COMMENT 'Pipeline metadata: table config, watermarks, run audit log';

CREATE SCHEMA IF NOT EXISTS bronze
  COMMENT 'Append-only raw copy of source tables, tagged with batch metadata';

CREATE SCHEMA IF NOT EXISTS silver
  COMMENT 'Cleaned, deduplicated, quality-checked tables';

CREATE SCHEMA IF NOT EXISTS gold
  COMMENT 'Analytics tables: dimensions, facts, and summaries';

-- COMMAND ----------

CREATE VOLUME IF NOT EXISTS nyc_taxi.landing.tlc_files
  COMMENT 'TLC source files: yellow/ (monthly Parquet), zones/ (lookup CSV)';

-- COMMAND ----------

SHOW SCHEMAS IN nyc_taxi;

-- COMMAND ----------

SHOW VOLUMES IN nyc_taxi.landing;