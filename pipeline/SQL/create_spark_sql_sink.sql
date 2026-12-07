-- Run in ManufacturingIoT after star.DimMachine, star.DimDate,
-- and star.FactSensorReading have been created.
-- Each Spark micro-batch is staged first. This procedure inserts the needed
-- dimensions and facts in one transaction, then clears the staged batch.
SET XACT_ABORT ON;
GO

IF DB_NAME() <> N'ManufacturingIoT'
    THROW 51000, 'Select ManufacturingIoT in SSMS.', 1;
IF OBJECT_ID(N'star.DimMachine', N'U') IS NULL
   OR OBJECT_ID(N'star.DimDate', N'U') IS NULL
   OR OBJECT_ID(N'star.FactSensorReading', N'U') IS NULL
    THROW 51002, 'Create the star warehouse tables before installing this sink.', 1;
IF SCHEMA_ID(N'streaming') IS NULL
    EXEC(N'CREATE SCHEMA streaming AUTHORIZATION dbo;');
GO

IF OBJECT_ID(N'streaming.SensorReadingStage', N'U') IS NULL
BEGIN
    CREATE TABLE streaming.SensorReadingStage (
        batch_id bigint NOT NULL,
        event_id char(36) NOT NULL,
        event_time datetime2(3) NULL,
        machine_id int NULL,
        temperature decimal(12,4) NULL,
        pressure decimal(12,4) NULL,
        vibration decimal(12,4) NULL,
        machine_status smallint NULL,
        humidity decimal(12,4) NULL,
        energy_consumption decimal(12,4) NULL,
        anomaly_flag bit NULL,
        predicted_remaining_life decimal(12,4) NULL,
        failure_type nvarchar(100) NULL,
        downtime_risk decimal(8,6) NULL,
        maintenance_required bit NULL,
        is_anomaly bit NULL,
        staged_at_utc datetime2(3) NOT NULL
            CONSTRAINT DF_SensorReadingStage_Staged DEFAULT SYSUTCDATETIME()
    );
    CREATE INDEX IX_SensorReadingStage_batch
        ON streaming.SensorReadingStage(batch_id, event_id);
END;
GO

CREATE OR ALTER PROCEDURE streaming.ApplySensorReadingBatch
    @batch_id bigint
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;
    BEGIN TRY
        BEGIN TRANSACTION;

        DECLARE @lock_result int;
        EXEC @lock_result = sys.sp_getapplock
            @Resource = N'SparkStarWarehouseSink',
            @LockMode = N'Exclusive',
            @LockOwner = N'Transaction',
            @LockTimeout = 30000;
        IF @lock_result < 0
            THROW 51001, 'Could not acquire the star-warehouse sink lock.', 1;

        SELECT event_id, event_time, machine_id, temperature, pressure, vibration,
               machine_status, humidity, energy_consumption, anomaly_flag,
               predicted_remaining_life, failure_type, downtime_risk,
               maintenance_required, is_anomaly
        INTO #batch
        FROM (
            SELECT CONVERT(uniqueidentifier, event_id) AS event_id, event_time,
                   machine_id, temperature, pressure, vibration, machine_status,
                   humidity, energy_consumption, anomaly_flag, predicted_remaining_life,
                   failure_type, downtime_risk, maintenance_required, is_anomaly,
                   ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY batch_id DESC) AS rn
            FROM streaming.SensorReadingStage WITH (UPDLOCK, HOLDLOCK)
            WHERE batch_id <= @batch_id
        ) AS staged
        WHERE rn = 1
          AND event_time IS NOT NULL
          AND machine_id IS NOT NULL
          AND temperature IS NOT NULL
          AND pressure IS NOT NULL
          AND vibration IS NOT NULL
          AND machine_status IN (0, 1, 2);

        INSERT star.DimMachine(machine_id)
        SELECT DISTINCT b.machine_id
        FROM #batch AS b
        WHERE NOT EXISTS (
            SELECT 1 FROM star.DimMachine AS d WITH (UPDLOCK, HOLDLOCK)
            WHERE d.machine_id = b.machine_id
        );

        INSERT star.DimDate(date_key)
        SELECT DISTINCT CAST(b.event_time AS date)
        FROM #batch AS b
        WHERE NOT EXISTS (
            SELECT 1 FROM star.DimDate AS d WITH (UPDLOCK, HOLDLOCK)
            WHERE d.date_key = CAST(b.event_time AS date)
        );

        INSERT star.FactSensorReading (
            event_id, machine_id, date_key, event_time, source_timestamp,
            temperature, pressure, vibration, machine_status, humidity,
            energy_consumption, anomaly_flag, predicted_remaining_life,
            failure_type, downtime_risk, maintenance_required, alert_count
        )
        SELECT b.event_id, b.machine_id, CAST(b.event_time AS date), b.event_time,
               b.event_time, b.temperature, b.pressure, b.vibration, b.machine_status,
               b.humidity, b.energy_consumption, b.anomaly_flag,
               b.predicted_remaining_life, b.failure_type, b.downtime_risk,
               b.maintenance_required, 0
        FROM #batch AS b
        WHERE NOT EXISTS (
            SELECT 1 FROM star.FactSensorReading AS f WITH (UPDLOCK, HOLDLOCK)
            WHERE f.event_id = b.event_id
        );

        DELETE FROM streaming.SensorReadingStage WHERE batch_id <= @batch_id;
        COMMIT TRANSACTION;
    END TRY
    BEGIN CATCH
        IF XACT_STATE() <> 0 ROLLBACK TRANSACTION;
        THROW;
    END CATCH
END;
GO

-- Power BI can use this view to see the warehouse fact plus a derived anomaly flag.
-- anomaly_flag is the dataset label; the failure-type condition is a separate
-- reporting rule and does not create a ThresholdViolation row.
CREATE OR ALTER VIEW star.vw_FactSensorReading
AS
SELECT f.event_id, f.machine_id, f.date_key, f.event_time, f.source_timestamp,
       f.temperature, f.pressure, f.vibration, f.machine_status, f.humidity,
       f.energy_consumption, f.anomaly_flag, f.predicted_remaining_life,
       f.failure_type, f.downtime_risk, f.maintenance_required, f.alert_count,
       CONVERT(bit, CASE
           WHEN f.anomaly_flag = 1
             OR (f.failure_type IS NOT NULL AND f.failure_type <> N'Normal')
           THEN 1 ELSE 0 END) AS is_anomaly
FROM star.FactSensorReading AS f;
GO
