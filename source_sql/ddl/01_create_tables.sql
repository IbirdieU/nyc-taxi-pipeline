/*
  NYC-3: Source tables in Azure SQL (simulated operational system).
  Idempotent and non-destructive: safe to re-run, never drops data.
  Design decisions: see Notion NYC-3.
*/

-- ============================================================
-- taxi_zones: lookup table, FULL load (no watermark)
-- ============================================================
IF OBJECT_ID(N'dbo.taxi_zones', N'U') IS NULL
BEGIN
    CREATE TABLE dbo.taxi_zones (
        LocationID    INT            NOT NULL,
        Borough       NVARCHAR(50)   NULL,
        Zone          NVARCHAR(100)  NULL,
        service_zone  NVARCHAR(50)   NULL,
        CONSTRAINT PK_taxi_zones PRIMARY KEY CLUSTERED (LocationID)
    );
END;
GO

-- ============================================================
-- taxi_trips: incremental source, watermark on updated_at
-- TLC column names kept as-is (renamed in Silver).
-- No FK to taxi_zones and no CHECK constraints: bad rows must
-- reach the pipeline so the DQ / quarantine logic can be tested.
-- ============================================================
IF OBJECT_ID(N'dbo.taxi_trips', N'U') IS NULL
BEGIN
    CREATE TABLE dbo.taxi_trips (
        trip_id                BIGINT IDENTITY(1,1) NOT NULL,
        VendorID               INT            NULL,
        tpep_pickup_datetime   DATETIME2(6)   NULL,
        tpep_dropoff_datetime  DATETIME2(6)   NULL,
        passenger_count        INT            NULL,
        trip_distance          DECIMAL(10,2)  NULL,
        RatecodeID             INT            NULL,
        store_and_fwd_flag     CHAR(1)        NULL,
        PULocationID           INT            NULL,
        DOLocationID           INT            NULL,
        payment_type           INT            NULL,
        fare_amount            DECIMAL(10,2)  NULL,
        extra                  DECIMAL(10,2)  NULL,
        mta_tax                DECIMAL(10,2)  NULL,
        tip_amount             DECIMAL(10,2)  NULL,
        tolls_amount           DECIMAL(10,2)  NULL,
        improvement_surcharge  DECIMAL(10,2)  NULL,
        total_amount           DECIMAL(10,2)  NULL,
        congestion_surcharge   DECIMAL(10,2)  NULL,
        Airport_fee            DECIMAL(10,2)  NULL,
        cbd_congestion_fee     DECIMAL(10,2)  NULL,
        created_at             DATETIME2(6)   NOT NULL
            CONSTRAINT DF_taxi_trips_created_at DEFAULT SYSDATETIME(),
        updated_at             DATETIME2(6)   NOT NULL
            CONSTRAINT DF_taxi_trips_updated_at DEFAULT SYSDATETIME(),
        CONSTRAINT PK_taxi_trips PRIMARY KEY CLUSTERED (trip_id)
    );
END;
GO

-- Watermark index: every incremental run filters on updated_at
-- and reads MAX(updated_at).
IF NOT EXISTS (
    SELECT 1 FROM sys.indexes
    WHERE name = N'IX_taxi_trips_updated_at'
      AND object_id = OBJECT_ID(N'dbo.taxi_trips')
)
    CREATE NONCLUSTERED INDEX IX_taxi_trips_updated_at
        ON dbo.taxi_trips (updated_at);
GO

-- Keep updated_at correct on every UPDATE, regardless of who runs it.
CREATE OR ALTER TRIGGER dbo.trg_taxi_trips_set_updated_at
ON dbo.taxi_trips
AFTER UPDATE
AS
BEGIN
    SET NOCOUNT ON;
    IF TRIGGER_NESTLEVEL() > 1 RETURN;   -- ignore the trigger's own UPDATE

    UPDATE t
       SET updated_at = SYSDATETIME()
      FROM dbo.taxi_trips AS t
      JOIN inserted       AS i ON i.trip_id = t.trip_id;
END;
GO