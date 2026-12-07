-- Run after create_warehouse_tables.sql. Sample changes roll back after verification.
SET XACT_ABORT ON;
BEGIN TRANSACTION;
DECLARE @normal uniqueidentifier = NEWID(), @hot uniqueidentifier = NEWID();
DECLARE @day date = '20260101';

IF NOT EXISTS (SELECT 1 FROM dw.DimMachine WHERE machine_id = 1)
    INSERT dw.DimMachine(machine_id) VALUES (1);
IF NOT EXISTS (SELECT 1 FROM dw.DimDate WHERE date_key = @day)
    INSERT dw.DimDate(date_key) VALUES (@day);

INSERT dw.DimRule(rule_code, metric_name, comparison_operator)
VALUES ('DEMO_TEMP_HIGH', 'temperature', '>'), ('DEMO_VIB_HIGH', 'vibration', '>');

INSERT dw.FactSensorReading
    (event_id, machine_id, date_key, event_time, temperature, pressure, vibration, machine_status)
VALUES
    (@normal, 1, @day, '2026-01-01T12:00:01', 60, 4, 2, 0),
    (@hot,    1, @day, '2026-01-01T12:00:20', 90, 6, 8, 1);

INSERT dw.FactThresholdViolation
    (event_id, rule_code, machine_id, date_key, observed_value, limit_value)
VALUES
    (@hot, 'DEMO_TEMP_HIGH', 1, @day, 90, 80),
    (@hot, 'DEMO_VIB_HIGH', 1, @day, 8, 5);

-- Aggregate each fact at its own grain.
DECLARE @readings int, @average decimal(16,6), @alerts int;
SELECT @readings = COUNT(*), @average = AVG(temperature)
FROM dw.FactSensorReading WHERE event_id IN (@normal, @hot);
SELECT @alerts = COUNT(*)
FROM dw.FactThresholdViolation WHERE event_id IN (@normal, @hot);

IF @readings <> 2 OR @average <> 75 OR @alerts <> 2
    THROW 50002, 'Unexpected warehouse totals.', 1;
SELECT @readings AS reading_count, @average AS average_temperature, @alerts AS alert_count;
ROLLBACK TRANSACTION;
