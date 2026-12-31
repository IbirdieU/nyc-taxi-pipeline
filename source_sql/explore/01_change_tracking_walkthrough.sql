/*
  NYC-45: Change Tracking walkthrough. Run the WHOLE file at once in VS Code (one batch).
  Needs source_sql/ddl/03_enable_change_tracking.sql first.

  It works only on synthetic trips that it inserts and deletes itself, inside one run:
  the rows are gone before any pipeline run can see them, so Bronze/Silver/Gold are not
  affected. Every change is logged in dbo.simulation_log under sim_run 'ctexplore_<UTC time>'.

  Steps (each statement commits on its own, so each gets its own CT version):
    1. insert trips A, B, C
    2. update A (tip +1), then update A again (tip +1)
    3. delete B
    4. insert D, then delete D
    5. clean-up: delete A and C
  After every step, CHANGETABLE(CHANGES ...) for these trips is saved into #ct twice:
    baseline v0 = version before step 1 (a reader that last synced before the inserts)
    baseline v1 = version after step 1  (a reader that already has A, B, C)

  Before running, try to answer the questions at the bottom of this file.
*/
SET NOCOUNT ON;

IF NOT EXISTS (SELECT 1 FROM sys.change_tracking_tables WHERE object_id = OBJECT_ID(N'dbo.taxi_trips'))
    THROW 50000, 'Change Tracking is off: run source_sql/ddl/03_enable_change_tracking.sql first', 1;

DECLARE @sim_run NVARCHAR(50) = N'ctexplore_' + FORMAT(SYSUTCDATETIME(), 'yyyyMMdd_HHmmss');
DECLARE @t       DATETIME2(6) = '2025-02-20T09:00:00';   -- pickup time of the synthetic trips
DECLARE @v0 BIGINT, @v1 BIGINT;

DROP TABLE IF EXISTS #ids;
DROP TABLE IF EXISTS #versions;
DROP TABLE IF EXISTS #ct;
CREATE TABLE #ids      (label CHAR(1) PRIMARY KEY, trip_id BIGINT NOT NULL);
CREATE TABLE #versions (step NVARCHAR(40), version_after BIGINT);
CREATE TABLE #ct (
    step             NVARCHAR(40),
    baseline         NVARCHAR(10),
    label            CHAR(1),
    trip_id          BIGINT,
    op               NCHAR(1),        -- SYS_CHANGE_OPERATION, relative to the baseline
    change_version   BIGINT,          -- SYS_CHANGE_VERSION: last change to the row
    creation_version BIGINT,          -- SYS_CHANGE_CREATION_VERSION: last insert of the row
    current_total    DECIMAL(10,2)    -- value in taxi_trips now (NULL if the row is gone)
);

-- One snapshot = CHANGETABLE for our synthetic trips since baseline @v, joined to the current row
DECLARE @snap NVARCHAR(MAX) = N'
INSERT INTO #ct (step, baseline, label, trip_id, op, change_version, creation_version, current_total)
SELECT @step, @baseline, x.label, ct.trip_id, ct.SYS_CHANGE_OPERATION, ct.SYS_CHANGE_VERSION,
       ct.SYS_CHANGE_CREATION_VERSION, t.total_amount
FROM CHANGETABLE(CHANGES dbo.taxi_trips, @v) AS ct
JOIN #ids AS x ON x.trip_id = ct.trip_id
LEFT JOIN dbo.taxi_trips AS t ON t.trip_id = ct.trip_id;';
DECLARE @params NVARCHAR(200) = N'@step NVARCHAR(40), @baseline NVARCHAR(10), @v BIGINT';

SET @v0 = CHANGE_TRACKING_CURRENT_VERSION();
INSERT INTO #versions VALUES (N'0 baseline (v0)', @v0);

-- ---------------------------------------------------------------- Step 1: insert A, B, C
INSERT INTO dbo.taxi_trips (VendorID, tpep_pickup_datetime, tpep_dropoff_datetime, passenger_count,
    trip_distance, RatecodeID, PULocationID, DOLocationID, payment_type,
    fare_amount, mta_tax, tip_amount, improvement_surcharge, total_amount)
VALUES (1, @t, DATEADD(MINUTE, 15, @t), 1, 2.50, 1, 161, 237, 1, 14.20, 0.50, 3.00, 1.00, 18.70);
INSERT INTO #ids VALUES ('A', SCOPE_IDENTITY());

INSERT INTO dbo.taxi_trips (VendorID, tpep_pickup_datetime, tpep_dropoff_datetime, passenger_count,
    trip_distance, RatecodeID, PULocationID, DOLocationID, payment_type,
    fare_amount, mta_tax, tip_amount, improvement_surcharge, total_amount)
VALUES (2, @t, DATEADD(MINUTE, 22, @t), 2, 4.10, 1, 132, 230, 1, 24.70, 0.50, 5.00, 1.00, 31.20);
INSERT INTO #ids VALUES ('B', SCOPE_IDENTITY());

INSERT INTO dbo.taxi_trips (VendorID, tpep_pickup_datetime, tpep_dropoff_datetime, passenger_count,
    trip_distance, RatecodeID, PULocationID, DOLocationID, payment_type,
    fare_amount, mta_tax, tip_amount, improvement_surcharge, total_amount)
VALUES (2, @t, DATEADD(MINUTE, 9, @t), 1, 1.30, 1, 236, 141, 2, 9.30, 0.50, 0.00, 1.00, 10.80);
INSERT INTO #ids VALUES ('C', SCOPE_IDENTITY());

INSERT INTO dbo.simulation_log (sim_run, change_type, trip_id, old_total_amount, new_total_amount)
SELECT @sim_run, N'ct_insert_' + i.label, i.trip_id, NULL, t.total_amount
FROM #ids AS i JOIN dbo.taxi_trips AS t ON t.trip_id = i.trip_id;

SET @v1 = CHANGE_TRACKING_CURRENT_VERSION();
INSERT INTO #versions VALUES (N'1 insert A, B, C (v1)', @v1);
EXEC sp_executesql @snap, @params, @step = N'1 insert A, B, C', @baseline = N'v0', @v = @v0;
EXEC sp_executesql @snap, @params, @step = N'1 insert A, B, C', @baseline = N'v1', @v = @v1;

-- ---------------------------------------------------------------- Step 2: update A twice
DECLARE @a BIGINT = (SELECT trip_id FROM #ids WHERE label = 'A');

UPDATE dbo.taxi_trips SET tip_amount = tip_amount + 1, total_amount = total_amount + 1 WHERE trip_id = @a;
UPDATE dbo.taxi_trips SET tip_amount = tip_amount + 1, total_amount = total_amount + 1 WHERE trip_id = @a;

INSERT INTO dbo.simulation_log (sim_run, change_type, trip_id, old_total_amount, new_total_amount)
SELECT @sim_run, N'ct_update_A_twice', @a, 18.70, total_amount FROM dbo.taxi_trips WHERE trip_id = @a;

INSERT INTO #versions VALUES (N'2 update A twice', CHANGE_TRACKING_CURRENT_VERSION());
EXEC sp_executesql @snap, @params, @step = N'2 update A twice', @baseline = N'v0', @v = @v0;
EXEC sp_executesql @snap, @params, @step = N'2 update A twice', @baseline = N'v1', @v = @v1;

-- ---------------------------------------------------------------- Step 3: delete B
DECLARE @b BIGINT = (SELECT trip_id FROM #ids WHERE label = 'B');

DELETE FROM dbo.taxi_trips WHERE trip_id = @b;
INSERT INTO dbo.simulation_log (sim_run, change_type, trip_id, old_total_amount, new_total_amount)
VALUES (@sim_run, N'ct_delete_B', @b, 31.20, NULL);

INSERT INTO #versions VALUES (N'3 delete B', CHANGE_TRACKING_CURRENT_VERSION());
EXEC sp_executesql @snap, @params, @step = N'3 delete B', @baseline = N'v0', @v = @v0;
EXEC sp_executesql @snap, @params, @step = N'3 delete B', @baseline = N'v1', @v = @v1;

-- ---------------------------------------------------------------- Step 4: insert D, then delete D
INSERT INTO dbo.taxi_trips (VendorID, tpep_pickup_datetime, tpep_dropoff_datetime, passenger_count,
    trip_distance, RatecodeID, PULocationID, DOLocationID, payment_type,
    fare_amount, mta_tax, tip_amount, improvement_surcharge, total_amount)
VALUES (1, @t, DATEADD(MINUTE, 30, @t), 1, 6.00, 1, 138, 162, 1, 30.30, 0.50, 7.00, 1.00, 38.80);
INSERT INTO #ids VALUES ('D', SCOPE_IDENTITY());
DECLARE @d BIGINT = (SELECT trip_id FROM #ids WHERE label = 'D');

DELETE FROM dbo.taxi_trips WHERE trip_id = @d;
INSERT INTO dbo.simulation_log (sim_run, change_type, trip_id, old_total_amount, new_total_amount)
VALUES (@sim_run, N'ct_insert_D', @d, NULL, 38.80),
       (@sim_run, N'ct_delete_D', @d, 38.80, NULL);

INSERT INTO #versions VALUES (N'4 insert D, delete D', CHANGE_TRACKING_CURRENT_VERSION());
EXEC sp_executesql @snap, @params, @step = N'4 insert D, delete D', @baseline = N'v0', @v = @v0;
EXEC sp_executesql @snap, @params, @step = N'4 insert D, delete D', @baseline = N'v1', @v = @v1;

-- ---------------------------------------------------------------- Step 5: clean-up, delete A and C
DELETE FROM dbo.taxi_trips WHERE trip_id IN (SELECT trip_id FROM #ids WHERE label IN ('A', 'C'));
INSERT INTO dbo.simulation_log (sim_run, change_type, trip_id, old_total_amount, new_total_amount)
SELECT @sim_run, N'ct_cleanup_' + label, trip_id, NULL, NULL FROM #ids WHERE label IN ('A', 'C');

INSERT INTO #versions VALUES (N'5 clean-up: delete A, C', CHANGE_TRACKING_CURRENT_VERSION());
EXEC sp_executesql @snap, @params, @step = N'5 clean-up: delete A, C', @baseline = N'v0', @v = @v0;
EXEC sp_executesql @snap, @params, @step = N'5 clean-up: delete A, C', @baseline = N'v1', @v = @v1;

-- ================================================================ Results
-- 1) Versions after each step
SELECT step, version_after FROM #versions ORDER BY version_after, step;

-- 2) What CHANGETABLE returned after each step, for each baseline
--    A trip that is missing for a step / baseline had no change since that baseline.
SELECT c.step, c.baseline, c.label, c.trip_id, c.op, c.change_version, c.creation_version, c.current_total
FROM #ct AS c
ORDER BY c.step, c.baseline, c.label;

-- 3) Validity window: a reader whose last version is below min_valid_version must reload in full
SELECT CHANGE_TRACKING_MIN_VALID_VERSION(OBJECT_ID(N'dbo.taxi_trips')) AS min_valid_version,
       CHANGE_TRACKING_CURRENT_VERSION()                              AS current_version,
       @v0 AS v0, @v1 AS v1, @sim_run AS sim_run;

-- 4) Clean-up check: no synthetic trip is left in the source
SELECT COUNT(*) AS synthetic_trips_left
FROM dbo.taxi_trips WHERE trip_id IN (SELECT trip_id FROM #ids);
-- Expected: 0

/*
  Questions: predict first, then compare with result 2.
  Q1. Step 2, baseline v0: A was inserted and then updated twice after v0. One row or three?
      Is its op I or U?
  Q2. Step 2, baseline v1: same trip A, but the reader already had it. What is the op now?
  Q3. Step 3: B is deleted. What are op and current_total for baseline v0 and for v1?
  Q4. Step 4: D was inserted and deleted between two snapshots. Does D appear at all?
      If yes, with which op?
  Q5. Step 2: each UPDATE also fires the trigger that sets updated_at. Did one UPDATE
      statement move the version by 1 or by 2? (result 1)
  Q6. Step 5: after the clean-up, which op does each trip show for v1? What would a pipeline
      that last synced at v1 do with them in Silver?
  Q7. If the pipeline last synced at v0 and only runs now, which of A, B, C, D does it need
      to delete in Silver? Which ones did it never load?
*/
