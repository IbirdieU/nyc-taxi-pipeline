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
NYC TLC Yellow Taxi trip records. The source is seeded with a 10% random sample of each
month (~350k trips/month) because cross-cloud writes from Databricks Free Edition to Azure
SQL run at ~150 rows/s.

## Results
TODO

## Lessons learned
TODO