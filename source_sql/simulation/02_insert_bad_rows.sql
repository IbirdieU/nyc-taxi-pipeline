/*
  NYC-6 simulation: insert rows that break the Silver DQ rules (NYC-19).
  Each row is logged in dbo.simulation_log with the rule it should trigger:
    bad_*  -> rejected, must land in silver.taxi_trips_quarantine
    warn_* -> must land in silver.taxi_trips and be counted in rows_warned
  Expected result: 3 rejected + 2 warned.

  Run BETWEEN pipeline runs (Test Run 2, NYC-32), never before the initial load.
*/
SET NOCOUNT ON;

DECLARE @sim_run NVARCHAR(50) = N'badrows_' + FORMAT(SYSUTCDATETIME(), 'yyyyMMdd_HHmmss');
DECLARE @t       DATETIME2(6) = '2025-02-10T10:00:00';   -- inside the simulated month

-- Warn (rule negative_total): negative total = refund / dispute, kept so revenue nets out
INSERT INTO dbo.taxi_trips (VendorID, tpep_pickup_datetime, tpep_dropoff_datetime, passenger_count,
    trip_distance, RatecodeID, PULocationID, DOLocationID, payment_type,
    fare_amount, mta_tax, improvement_surcharge, total_amount)
OUTPUT @sim_run, N'warn_negative_total', inserted.trip_id, NULL, inserted.total_amount
  INTO dbo.simulation_log (sim_run, change_type, trip_id, old_total_amount, new_total_amount)
VALUES (2, @t, DATEADD(MINUTE, 12, @t), 1, 2.10, 1, 161, 237, 2, -12.50, 0.50, 1.00, -11.00);

-- Reject (rule dropoff_before_pickup)
INSERT INTO dbo.taxi_trips (VendorID, tpep_pickup_datetime, tpep_dropoff_datetime, passenger_count,
    trip_distance, RatecodeID, PULocationID, DOLocationID, payment_type,
    fare_amount, mta_tax, improvement_surcharge, total_amount)
OUTPUT @sim_run, N'bad_dropoff_before_pickup', inserted.trip_id, NULL, inserted.total_amount
  INTO dbo.simulation_log (sim_run, change_type, trip_id, old_total_amount, new_total_amount)
VALUES (1, @t, DATEADD(MINUTE, -20, @t), 1, 3.40, 1, 236, 141, 1, 18.40, 0.50, 1.00, 19.90);

-- Reject (rule pickup_null)
INSERT INTO dbo.taxi_trips (VendorID, tpep_pickup_datetime, tpep_dropoff_datetime, passenger_count,
    trip_distance, RatecodeID, PULocationID, DOLocationID, payment_type,
    fare_amount, mta_tax, improvement_surcharge, total_amount)
OUTPUT @sim_run, N'bad_null_pickup', inserted.trip_id, NULL, inserted.total_amount
  INTO dbo.simulation_log (sim_run, change_type, trip_id, old_total_amount, new_total_amount)
VALUES (2, NULL, DATEADD(MINUTE, 15, @t), 2, 4.00, 1, 142, 48, 1, 21.20, 0.50, 1.00, 22.70);

-- Reject (rule invalid_location_id): pickup location outside 1-265
INSERT INTO dbo.taxi_trips (VendorID, tpep_pickup_datetime, tpep_dropoff_datetime, passenger_count,
    trip_distance, RatecodeID, PULocationID, DOLocationID, payment_type,
    fare_amount, mta_tax, improvement_surcharge, total_amount)
OUTPUT @sim_run, N'bad_unknown_location', inserted.trip_id, NULL, inserted.total_amount
  INTO dbo.simulation_log (sim_run, change_type, trip_id, old_total_amount, new_total_amount)
VALUES (1, @t, DATEADD(MINUTE, 9, @t), 1, 1.80, 1, 999, 230, 2, 11.40, 0.50, 1.00, 12.90);

-- Warn (rule zero_distance)
INSERT INTO dbo.taxi_trips (VendorID, tpep_pickup_datetime, tpep_dropoff_datetime, passenger_count,
    trip_distance, RatecodeID, PULocationID, DOLocationID, payment_type,
    fare_amount, mta_tax, improvement_surcharge, total_amount)
OUTPUT @sim_run, N'warn_zero_distance', inserted.trip_id, NULL, inserted.total_amount
  INTO dbo.simulation_log (sim_run, change_type, trip_id, old_total_amount, new_total_amount)
VALUES (2, @t, DATEADD(MINUTE, 3, @t), 1, 0.00, 1, 161, 161, 2, 3.00, 0.50, 1.00, 4.50);

-- Verify
SELECT l.change_type, l.trip_id, t.tpep_pickup_datetime, t.tpep_dropoff_datetime,
       t.PULocationID, t.fare_amount, t.total_amount, t.updated_at
FROM dbo.simulation_log AS l
JOIN dbo.taxi_trips     AS t ON t.trip_id = l.trip_id
WHERE l.sim_run = @sim_run
ORDER BY l.trip_id;
-- Expected: 5 rows, one per change_type (3 bad_* rejected, 2 warn_* warned in Silver)