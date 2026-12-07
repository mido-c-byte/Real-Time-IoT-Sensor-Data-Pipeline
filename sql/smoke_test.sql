-- In SSMS, run after sensor_schema.sql and dashboard_views.sql in a fresh test database.
-- Run the entire script with the background worker paused. Sample rows remain for inspection.
SET XACT_ABORT ON;
IF EXISTS (SELECT 1 FROM dbo.RawEvent) OR EXISTS (SELECT 1 FROM dbo.Machine)
    THROW 50001, 'Use an empty test database for this fixture.', 1;

DECLARE @normal uniqueidentifier = NEWID(), @hot uniqueidentifier = NEWID(),
        @bad uniqueidentifier = NEWID();

-- 1. Normal reading
BEGIN TRANSACTION;
INSERT dbo.Machine(machine_id) VALUES (1);
INSERT dbo.RawEvent(event_id, machine_id, source_name, source_row, raw_record, outcome)
VALUES (@normal, 1, 'demo', 1, '1,2026-01-01 12:00:01,60,4,2,0', 'accepted');
INSERT dbo.SensorReading(event_id, event_time, temperature, pressure, vibration, machine_status)
VALUES (@normal, '20260101 12:00:01', 60, 4, 2, 0);
COMMIT;

-- 2. Hot reading and its threshold violation
BEGIN TRANSACTION;
INSERT dbo.RawEvent(event_id, machine_id, source_name, source_row, raw_record, outcome)
VALUES (@hot, 1, 'demo', 2, '1,2026-01-01 12:00:20,90,6,4,1', 'accepted');
INSERT dbo.SensorReading(event_id, event_time, temperature, pressure, vibration, machine_status)
VALUES (@hot, '20260101 12:00:20', 90, 6, 4, 1);
INSERT dbo.ThresholdViolation(event_id, rule_code, metric_name, observed_value, limit_value)
VALUES (@hot, 'TEMP_HIGH', 'temperature', 90, 80);
COMMIT;

-- 3. Rejected input
BEGIN TRANSACTION;
INSERT dbo.RawEvent(event_id, machine_id, source_name, source_row, raw_record, outcome)
VALUES (@bad, NULL, 'demo', 3, ',2026-01-01 12:00:30,65,4,2,0', 'rejected');
INSERT dbo.RejectedReading(event_id, reason) VALUES (@bad, 'missing machine_id');
COMMIT;

-- 4. Process the three committed events and verify the results.
IF (SELECT COUNT(*) FROM dbo.DashboardQueue) <> 3
    THROW 50002, 'Expected three queued events.', 1;
EXEC dbo.RefreshDashboard @batch_size = 500;
IF EXISTS (SELECT 1 FROM dbo.DashboardQueue)
    THROW 50003, 'Expected the queue to be empty after refresh.', 1;

IF (SELECT COUNT(*) FROM dbo.vw_MachineStatus) <> 1
    OR NOT EXISTS (SELECT 1 FROM dbo.vw_MachineStatus WHERE event_id = @hot
                   AND machine_id = 1 AND temperature = 90 AND machine_status = 1)
    THROW 50004, 'Unexpected latest machine reading.', 1;
IF (SELECT COUNT(*) FROM dbo.vw_MachineMinute) <> 1
    OR NOT EXISTS (SELECT 1 FROM dbo.vw_MachineMinute WHERE machine_id = 1
                   AND minute_start = '20260101 12:00:00' AND reading_count = 2
                   AND avg_temperature = 75 AND max_temperature = 90
                   AND avg_pressure = 5 AND avg_vibration = 3)
    THROW 50005, 'Unexpected minute summary.', 1;
IF (SELECT COUNT(*) FROM dbo.vw_Alerts) <> 1
    OR NOT EXISTS (SELECT 1 FROM dbo.vw_Alerts WHERE event_id = @hot AND rule_code = 'TEMP_HIGH'
                   AND observed_value = 90 AND limit_value = 80)
    THROW 50006, 'Unexpected threshold violation.', 1;
IF (SELECT COUNT(*) FROM dbo.vw_RejectedEvents) <> 1
    OR NOT EXISTS (SELECT 1 FROM dbo.vw_RejectedEvents WHERE event_id = @bad AND reason = 'missing machine_id')
    THROW 50007, 'Unexpected rejection.', 1;

SELECT * FROM dbo.vw_MachineStatus;
SELECT * FROM dbo.vw_MachineMinute;
SELECT * FROM dbo.vw_Alerts;
SELECT * FROM dbo.vw_RejectedEvents;
PRINT 'Smoke test passed.';
