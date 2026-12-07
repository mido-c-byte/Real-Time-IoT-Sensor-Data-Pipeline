-- Run once in ManufacturingIoT. One fact row represents one accepted event.
SET XACT_ABORT ON;
IF DB_NAME() <> N'ManufacturingIoT'
    THROW 50100, 'Select ManufacturingIoT in SSMS.', 1;

BEGIN TRANSACTION;
IF SCHEMA_ID(N'star') IS NULL
    EXEC(N'CREATE SCHEMA star AUTHORIZATION dbo;');

CREATE TABLE star.DimMachine (
    machine_id int PRIMARY KEY
);

CREATE TABLE star.DimDate (
    date_key date PRIMARY KEY,
    calendar_year AS YEAR(date_key),
    calendar_quarter AS DATEPART(quarter, date_key),
    calendar_month AS MONTH(date_key),
    day_of_month AS DAY(date_key)
);

CREATE TABLE star.FactSensorReading (
    event_id uniqueidentifier PRIMARY KEY,
    machine_id int NOT NULL REFERENCES star.DimMachine(machine_id),
    date_key date NOT NULL REFERENCES star.DimDate(date_key),
    event_time datetime2(3) NOT NULL,
    source_timestamp datetime2(3) NULL,
    temperature decimal(12,4) NOT NULL,
    pressure decimal(12,4) NOT NULL,
    vibration decimal(12,4) NOT NULL,
    machine_status smallint NOT NULL CHECK (machine_status IN (0, 1, 2)),
    humidity decimal(12,4) NULL,
    energy_consumption decimal(12,4) NULL,
    anomaly_flag bit NULL,
    predicted_remaining_life decimal(12,4) NULL,
    failure_type nvarchar(100) NULL,
    downtime_risk decimal(8,6) NULL,
    maintenance_required bit NULL,
    -- Number of threshold rules triggered by this reading, independent of anomaly_flag.
    alert_count bigint NOT NULL DEFAULT 0 CHECK (alert_count >= 0),
    CHECK (date_key = CAST(event_time AS date))
);

CREATE INDEX IX_StarReading_machine_time ON star.FactSensorReading(machine_id, event_time);
COMMIT;
