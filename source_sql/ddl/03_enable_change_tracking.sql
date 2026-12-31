/*
  NYC-45: enable SQL Server Change Tracking (CT) on dbo.taxi_trips.

  CT records which primary keys changed (I / U / D) and a version number tied to the
  committing transaction, in internal tables. It adds no column to taxi_trips and needs
  no change in the application that writes trips.

  The pipeline does not use CT yet (it still extracts by updated_at), so turning it on
  changes nothing downstream. Each write to taxi_trips now also records a CT entry, so
  bulk inserts (seeding) get slightly slower.

  Idempotent. Run in VS Code against Azure SQL (not in Databricks).
*/
SET NOCOUNT ON;

-- Database level: keep change information for 7 days, clean up older entries automatically.
-- A reader that falls more than 7 days behind must reload the table in full.
IF NOT EXISTS (SELECT 1 FROM sys.change_tracking_databases WHERE database_id = DB_ID())
    ALTER DATABASE CURRENT SET CHANGE_TRACKING = ON (CHANGE_RETENTION = 7 DAYS, AUTO_CLEANUP = ON);
GO

-- Table level. TRACK_COLUMNS_UPDATED = OFF: we only need to know that a row changed,
-- then we read its current values (ON would also record which columns changed).
IF NOT EXISTS (SELECT 1 FROM sys.change_tracking_tables WHERE object_id = OBJECT_ID(N'dbo.taxi_trips'))
    ALTER TABLE dbo.taxi_trips ENABLE CHANGE_TRACKING WITH (TRACK_COLUMNS_UPDATED = OFF);
GO

-- Verify
SELECT DB_NAME(database_id)        AS database_name,
       retention_period,
       retention_period_units_desc,
       is_auto_cleanup_on
FROM sys.change_tracking_databases
WHERE database_id = DB_ID();
-- Expected: 1 row, 7 DAYS, is_auto_cleanup_on = 1

SELECT OBJECT_SCHEMA_NAME(object_id) + N'.' + OBJECT_NAME(object_id) AS table_name,
       is_track_columns_updated_on,
       begin_version,
       min_valid_version
FROM sys.change_tracking_tables;
-- Expected: 1 row, dbo.taxi_trips

SELECT CHANGE_TRACKING_CURRENT_VERSION() AS current_version;
-- Expected: a number (0 or small right after enabling); it grows with every committed change

/* To turn Change Tracking off again (table first, then database):
ALTER TABLE dbo.taxi_trips DISABLE CHANGE_TRACKING;
ALTER DATABASE CURRENT SET CHANGE_TRACKING = OFF;
*/
