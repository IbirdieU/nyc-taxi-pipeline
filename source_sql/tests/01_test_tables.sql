/*
  NYC-3 test: identity, defaults, and the updated_at trigger.
  Leaves no data behind.
*/

-- 1. Insert a test row: trip_id, created_at, updated_at should fill automatically
INSERT INTO dbo.taxi_trips (VendorID, fare_amount, total_amount)
VALUES (1, 10.00, 12.50);

DECLARE @id BIGINT = SCOPE_IDENTITY();
SELECT trip_id, created_at, updated_at FROM dbo.taxi_trips WHERE trip_id = @id;

-- 2. Update it after a short delay: updated_at must change, created_at must not
WAITFOR DELAY '00:00:02';
UPDATE dbo.taxi_trips SET tip_amount = 3.00 WHERE trip_id = @id;

SELECT trip_id, created_at, updated_at,
       CASE WHEN updated_at > created_at THEN 'PASS' ELSE 'FAIL' END AS trigger_check
FROM dbo.taxi_trips WHERE trip_id = @id;

-- 3. Clean up
DELETE FROM dbo.taxi_trips WHERE trip_id = @id;

-- 4. Reset identity so the first seeded trip gets trip_id = 1
DBCC CHECKIDENT ('dbo.taxi_trips', RESEED, 0);