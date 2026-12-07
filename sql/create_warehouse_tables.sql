-- Step 1. In SSMS, select the new ManufacturingIoT database, then run this file once.
SET XACT_ABORT ON;
IF DB_NAME() <> N'ManufacturingIoT'
    THROW 50001, 'Select ManufacturingIoT in the SSMS database dropdown.', 1;

BEGIN TRANSACTION;
IF SCHEMA_ID(N'dw') IS NULL
    EXEC(N'CREATE SCHEMA dw AUTHORIZATION dbo;');

-- Step 2. Dimensions shared by the two facts.
CREATE TABLE dw.DimMachine (
    machine_id int NOT NULL PRIMARY KEY
);

CREATE TABLE dw.DimDate (
    date_key date NOT NULL PRIMARY KEY,
    calendar_year AS YEAR(date_key),
    calendar_quarter AS DATEPART(quarter, date_key),
    calendar_month AS MONTH(date_key),
    day_of_month AS DAY(date_key)
);

CREATE TABLE dw.DimRule (
    rule_code varchar(64) NOT NULL PRIMARY KEY,
    metric_name varchar(32) NOT NULL,
    comparison_operator varchar(2) NOT NULL
        CHECK (comparison_operator IN ('>', '>=', '<', '<='))
);

-- Step 3. One accepted event per row. The loader supplies a stable event_id.
CREATE TABLE dw.FactSensorReading (
    event_id uniqueidentifier NOT NULL PRIMARY KEY,
    machine_id int NOT NULL REFERENCES dw.DimMachine(machine_id),
    date_key date NOT NULL REFERENCES dw.DimDate(date_key),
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
    CHECK (date_key = CAST(event_time AS date)),
    UNIQUE (event_id, machine_id, date_key)
);

CREATE INDEX IX_FactSensorReading_machine_time
    ON dw.FactSensorReading(machine_id, event_time);

-- Step 4. One rule per event. The composite foreign key ensures that an
-- alert and its reading always refer to the same machine and date.
CREATE TABLE dw.FactThresholdViolation (
    event_id uniqueidentifier NOT NULL,
    rule_code varchar(64) NOT NULL REFERENCES dw.DimRule(rule_code),
    machine_id int NOT NULL REFERENCES dw.DimMachine(machine_id),
    date_key date NOT NULL REFERENCES dw.DimDate(date_key),
    observed_value decimal(12,4) NOT NULL,
    limit_value decimal(12,4) NOT NULL,
    PRIMARY KEY (event_id, rule_code),
    FOREIGN KEY (event_id, machine_id, date_key)
        REFERENCES dw.FactSensorReading(event_id, machine_id, date_key)
);
COMMIT TRANSACTION;
