/*
  NYC-6: Log of every change made by the simulation scripts.
  Used by the tests (NYC-32) to check that each simulated change reached Silver
  or quarantine. Not part of the pipeline (not listed in table_config).
  Idempotent and non-destructive.
*/
IF OBJECT_ID(N'dbo.simulation_log', N'U') IS NULL
BEGIN
    CREATE TABLE dbo.simulation_log (
        log_id            BIGINT IDENTITY(1,1) NOT NULL,
        sim_run           NVARCHAR(50)   NOT NULL,   -- e.g. update_20261023_101500
        change_type       NVARCHAR(50)   NOT NULL,   -- update_tip, bad_null_pickup, warn_zero_distance, ...
        trip_id           BIGINT         NOT NULL,
        old_total_amount  DECIMAL(10,2)  NULL,
        new_total_amount  DECIMAL(10,2)  NULL,
        logged_at         DATETIME2(6)   NOT NULL
            CONSTRAINT DF_simulation_log_logged_at DEFAULT SYSDATETIME(),
        CONSTRAINT PK_simulation_log PRIMARY KEY CLUSTERED (log_id)
    );
END;
GO