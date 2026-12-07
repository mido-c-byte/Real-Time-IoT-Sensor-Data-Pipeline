-- Run in the database containing dbo.SensorReading and dbo.ThresholdViolation.
-- These reporting views also work with history loaded before installation.
IF SCHEMA_ID(N'dw') IS NULL
    EXEC(N'CREATE SCHEMA dw AUTHORIZATION dbo;');
GO

-- One row per registered machine, including machines awaiting a first reading.
CREATE OR ALTER VIEW dw.DimMachine AS
SELECT machine_id
FROM dbo.Machine;
GO

-- One row per observed event date. Keep the time basis supplied by the writer.
CREATE OR ALTER VIEW dw.DimDate AS
SELECT calendar_date AS date_key, calendar_date,
       YEAR(calendar_date) AS calendar_year,
       DATEPART(quarter, calendar_date) AS calendar_quarter,
       MONTH(calendar_date) AS calendar_month,
       DAY(calendar_date) AS day_of_month
FROM (
    SELECT DISTINCT CAST(event_time AS date) AS calendar_date
    FROM dbo.SensorReading
) AS dates;
GO

-- One row per observed rule. The writer does not currently store its operator.
-- Keep the actual metric and limit on each violation for historical accuracy.
CREATE OR ALTER VIEW dw.DimRule AS
SELECT DISTINCT rule_code
FROM dbo.ThresholdViolation;
GO

-- Grain: one accepted reading. Logical key: event_id.
CREATE OR ALTER VIEW dw.FactSensorReading AS
SELECT r.event_id, e.machine_id, CAST(r.event_time AS date) AS date_key,
       r.event_time, r.source_timestamp, e.received_at_utc,
       r.temperature, r.pressure, r.vibration, r.humidity, r.energy_consumption,
       r.machine_status, r.anomaly_flag, r.predicted_remaining_life,
       r.failure_type, r.downtime_risk, r.maintenance_required
FROM dbo.SensorReading AS r
JOIN dbo.RawEvent AS e ON e.event_id = r.event_id;
GO

-- Grain: one triggered rule per accepted reading. Logical key: (event_id, rule_code).
CREATE OR ALTER VIEW dw.FactThresholdViolation AS
SELECT r.event_id, r.machine_id, r.date_key, r.event_time,
       v.rule_code, v.metric_name, v.observed_value, v.limit_value
FROM dbo.ThresholdViolation AS v
JOIN dw.FactSensorReading AS r ON r.event_id = v.event_id;
GO
