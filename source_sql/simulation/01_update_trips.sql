/*
  NYC-6 simulation: correct the tip on N existing card trips.
  Simulates late corrections in the operational system. The updated_at trigger
  must move updated_at forward, so the next incremental run picks these rows up.

  Run BETWEEN pipeline runs (Test Run 2, NYC-32), never before the initial load.
  Each run changes a new random set of trips and logs them in dbo.simulation_log.
*/
SET NOCOUNT ON;

DECLARE @n       INT          = 1000;
DECLARE @sim_run NVARCHAR(50) = N'update_' + FORMAT(SYSUTCDATETIME(), 'yyyyMMdd_HHmmss');

-- 1. Pick random card trips (tips are only recorded for card payments)
DROP TABLE IF EXISTS #picked;
SELECT TOP (@n) trip_id
INTO #picked
FROM dbo.taxi_trips
WHERE payment_type = 1
  AND tip_amount   IS NOT NULL
  AND total_amount IS NOT NULL
ORDER BY NEWID();

-- 2. Add $1.00 to tip and total; log old/new totals
BEGIN TRANSACTION;

UPDATE t
   SET tip_amount   = t.tip_amount   + 1.00,
       total_amount = t.total_amount + 1.00
OUTPUT @sim_run, N'update_tip', inserted.trip_id,
       deleted.total_amount, inserted.total_amount
  INTO dbo.simulation_log (sim_run, change_type, trip_id, old_total_amount, new_total_amount)
  FROM dbo.taxi_trips AS t
  JOIN #picked        AS p ON p.trip_id = t.trip_id;

COMMIT TRANSACTION;

-- 3. Verify: every changed trip has updated_at later than created_at (trigger fired)
SELECT @sim_run                                              AS sim_run,
       COUNT(*)                                              AS trips_updated,
       SUM(CASE WHEN t.updated_at > t.created_at THEN 1 ELSE 0 END) AS updated_at_moved,
       SUM(l.new_total_amount - l.old_total_amount)          AS total_amount_delta,
       MIN(t.updated_at)                                     AS min_updated_at_utc,
       MAX(t.updated_at)                                     AS max_updated_at_utc
FROM dbo.simulation_log AS l
JOIN dbo.taxi_trips     AS t ON t.trip_id = l.trip_id
WHERE l.sim_run = @sim_run;
-- Expected: trips_updated = updated_at_moved = 1000, total_amount_delta = 1000.00