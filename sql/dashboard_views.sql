-- Install after sensor_schema.sql with ingestion paused. Run the entire file in SSMS.
-- History is append-only. Insert RawEvent and ALL its details/alerts in the same transaction.
-- Run this setup once. The three history-reading queries in the worker only join queued IDs.
SET XACT_ABORT ON;
BEGIN TRANSACTION;

CREATE TABLE dbo.DashboardQueue (
    queue_id bigint IDENTITY PRIMARY KEY,
    event_id uniqueidentifier NOT NULL
);
CREATE TABLE dbo.DashboardLatest (
    machine_id int PRIMARY KEY, event_id uniqueidentifier NOT NULL,
    event_time datetime2(3) NOT NULL, received_at_utc datetime2(3) NOT NULL,
    machine_status smallint NOT NULL, temperature decimal(12,4) NOT NULL,
    pressure decimal(12,4) NOT NULL, vibration decimal(12,4) NOT NULL
);
CREATE TABLE dbo.DashboardMinute (
    machine_id int NOT NULL, minute_start datetime2(0) NOT NULL,
    reading_count bigint NOT NULL, max_temperature decimal(12,4) NOT NULL,
    sum_temperature decimal(28,4) NOT NULL, sum_pressure decimal(28,4) NOT NULL,
    sum_vibration decimal(28,4) NOT NULL, PRIMARY KEY(machine_id, minute_start)
);
CREATE TABLE dbo.DashboardAlert (
    event_time datetime2(3) NOT NULL, event_id uniqueidentifier NOT NULL,
    rule_code varchar(64) NOT NULL, machine_id int NOT NULL, metric_name varchar(32) NOT NULL,
    observed_value decimal(12,4) NOT NULL, limit_value decimal(12,4) NOT NULL,
    PRIMARY KEY(event_time DESC, event_id, rule_code)
);
CREATE TABLE dbo.DashboardRejection (
    received_at_utc datetime2(3) NOT NULL, event_id uniqueidentifier NOT NULL,
    machine_id int NULL, source_name nvarchar(256) NOT NULL, source_row int NULL,
    reason nvarchar(1000) NOT NULL, PRIMARY KEY(received_at_utc DESC, event_id)
);

-- One-time seed for previously committed history, skipped naturally on an empty database.
INSERT dbo.DashboardQueue(event_id) SELECT event_id FROM dbo.RawEvent;
GO
CREATE OR ALTER TRIGGER dbo.QueueDashboardEvent ON dbo.RawEvent AFTER INSERT AS
BEGIN
    SET NOCOUNT ON;
    INSERT dbo.DashboardQueue(event_id) SELECT event_id FROM inserted;
END;
GO
COMMIT TRANSACTION;
GO

CREATE OR ALTER PROCEDURE dbo.RefreshDashboard @batch_size int = 500 AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;
    IF @batch_size IS NULL OR @batch_size NOT BETWEEN 1 AND 5000
        THROW 50000, 'Choose a batch size between 1 and 5000.', 1;
    BEGIN TRY
        BEGIN TRANSACTION;
        DECLARE @lock_result int;
        EXEC @lock_result = sys.sp_getapplock @Resource = 'RefreshDashboard',
             @LockMode = 'Exclusive', @LockOwner = 'Transaction', @LockTimeout = 0;
        IF @lock_result < 0
        BEGIN
            ROLLBACK TRANSACTION;
            RETURN;
        END;

        CREATE TABLE #batch(event_id uniqueidentifier PRIMARY KEY);
        ;WITH next_batch AS (
            SELECT TOP (@batch_size) queue_id, event_id
            FROM dbo.DashboardQueue ORDER BY queue_id
        )
        DELETE FROM next_batch OUTPUT deleted.event_id INTO #batch;
        IF NOT EXISTS (SELECT 1 FROM #batch)
        BEGIN
            COMMIT TRANSACTION;
            RETURN;
        END;

        SELECT e.machine_id, r.event_id, r.event_time, e.received_at_utc,
               r.machine_status, r.temperature, r.pressure, r.vibration,
               DATEADD(minute, DATEDIFF(minute, CAST(r.event_time AS date), r.event_time),
                       CAST(CAST(r.event_time AS date) AS datetime2(0))) AS minute_start
        INTO #readings FROM #batch b
        JOIN dbo.SensorReading r ON r.event_id = b.event_id
        JOIN dbo.RawEvent e ON e.event_id = b.event_id;

        ;WITH ranked AS (
            SELECT *, ROW_NUMBER() OVER (PARTITION BY machine_id ORDER BY
                event_time DESC, received_at_utc DESC, event_id DESC) AS position
            FROM #readings
        )
        SELECT * INTO #latest FROM ranked WHERE position = 1;

        UPDATE d SET event_id = s.event_id, event_time = s.event_time,
            received_at_utc = s.received_at_utc, machine_status = s.machine_status,
            temperature = s.temperature, pressure = s.pressure, vibration = s.vibration
        FROM dbo.DashboardLatest d JOIN #latest s ON s.machine_id = d.machine_id
        WHERE s.event_time > d.event_time OR (s.event_time = d.event_time AND
            (s.received_at_utc > d.received_at_utc OR
            (s.received_at_utc = d.received_at_utc AND s.event_id > d.event_id)));
        INSERT dbo.DashboardLatest
        SELECT machine_id,event_id,event_time,received_at_utc,machine_status,temperature,pressure,vibration
        FROM #latest s WHERE NOT EXISTS (
            SELECT 1 FROM dbo.DashboardLatest d WHERE d.machine_id = s.machine_id);

        SELECT machine_id, minute_start, COUNT_BIG(*) AS reading_count,
            MAX(temperature) AS max_temperature, SUM(temperature) AS sum_temperature,
            SUM(pressure) AS sum_pressure, SUM(vibration) AS sum_vibration
        INTO #minutes FROM #readings GROUP BY machine_id, minute_start;

        UPDATE d SET reading_count = d.reading_count + s.reading_count,
            max_temperature = CASE WHEN s.max_temperature > d.max_temperature
                                   THEN s.max_temperature ELSE d.max_temperature END,
            sum_temperature = d.sum_temperature + s.sum_temperature,
            sum_pressure = d.sum_pressure + s.sum_pressure,
            sum_vibration = d.sum_vibration + s.sum_vibration
        FROM dbo.DashboardMinute d JOIN #minutes s
          ON d.machine_id = s.machine_id AND d.minute_start = s.minute_start;
        INSERT dbo.DashboardMinute
        SELECT machine_id,minute_start,reading_count,max_temperature,sum_temperature,sum_pressure,sum_vibration
        FROM #minutes s WHERE NOT EXISTS (
            SELECT 1 FROM dbo.DashboardMinute d
            WHERE d.machine_id = s.machine_id AND d.minute_start = s.minute_start);

        INSERT dbo.DashboardAlert
        SELECT r.event_time,r.event_id,v.rule_code,r.machine_id,v.metric_name,v.observed_value,v.limit_value
        FROM #readings r JOIN dbo.ThresholdViolation v ON v.event_id = r.event_id;
        INSERT dbo.DashboardRejection
        SELECT e.received_at_utc,e.event_id,e.machine_id,e.source_name,e.source_row,r.reason
        FROM #batch b JOIN dbo.RejectedReading r ON r.event_id = b.event_id
        JOIN dbo.RawEvent e ON e.event_id = b.event_id;
        COMMIT TRANSACTION;
    END TRY
    BEGIN CATCH
        IF XACT_STATE() <> 0 ROLLBACK TRANSACTION;
        THROW;
    END CATCH;
END;
GO
CREATE OR ALTER VIEW dbo.vw_MachineStatus AS
SELECT m.machine_id, d.event_id, d.event_time AS last_reading_time,
       d.machine_status, d.temperature, d.pressure, d.vibration
FROM dbo.Machine m LEFT JOIN dbo.DashboardLatest d ON d.machine_id = m.machine_id;
GO
CREATE OR ALTER VIEW dbo.vw_MachineMinute AS
SELECT machine_id, minute_start, reading_count,
       CAST(sum_temperature / reading_count AS decimal(16,6)) AS avg_temperature, max_temperature,
       CAST(sum_pressure / reading_count AS decimal(16,6)) AS avg_pressure,
       CAST(sum_vibration / reading_count AS decimal(16,6)) AS avg_vibration
FROM dbo.DashboardMinute;
GO
CREATE OR ALTER VIEW dbo.vw_Alerts AS
SELECT machine_id,event_time,event_id,rule_code,metric_name,observed_value,limit_value
FROM dbo.DashboardAlert;
GO
CREATE OR ALTER VIEW dbo.vw_RejectedEvents AS
SELECT received_at_utc,event_id,machine_id,source_name,source_row,reason
FROM dbo.DashboardRejection;
GO
