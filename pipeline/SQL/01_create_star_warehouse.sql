/* Run in ManufacturingIoT, then run create_spark_sql_sink.sql. */
SET NOCOUNT ON;
SET XACT_ABORT ON;
GO
IF DB_NAME() <> N'ManufacturingIoT'
    THROW 51000, 'Select ManufacturingIoT before running this script.', 1;
GO
IF SCHEMA_ID(N'star') IS NULL
    EXEC(N'CREATE SCHEMA star AUTHORIZATION dbo;');
GO
IF OBJECT_ID(N'star.DimMachine', N'U') IS NULL
BEGIN
    CREATE TABLE star.DimMachine
    (
        machine_id int NOT NULL,
        CONSTRAINT PK_DimMachine PRIMARY KEY CLUSTERED (machine_id)
    );
END;
GO
IF OBJECT_ID(N'star.DimDate', N'U') IS NULL
BEGIN
    CREATE TABLE star.DimDate
    (
        date_key date NOT NULL,
        calendar_year AS DATEPART(year, date_key),
        calendar_quarter AS DATEPART(quarter, date_key),
        calendar_month AS DATEPART(month, date_key),
        day_of_month AS DATEPART(day, date_key),
        CONSTRAINT PK_DimDate PRIMARY KEY CLUSTERED (date_key)
    );
END;
GO
IF OBJECT_ID(N'star.FactSensorReading', N'U') IS NULL
BEGIN
    CREATE TABLE star.FactSensorReading
    (
        event_id uniqueidentifier NOT NULL,
        machine_id int NOT NULL,
        date_key date NOT NULL,
        event_time datetime2(3) NOT NULL,
        source_timestamp datetime2(3) NULL,
        temperature decimal(12,4) NOT NULL,
        pressure decimal(12,4) NOT NULL,
        vibration decimal(12,4) NOT NULL,
        machine_status smallint NOT NULL,
        humidity decimal(12,4) NULL,
        energy_consumption decimal(12,4) NULL,
        anomaly_flag bit NULL,
        predicted_remaining_life decimal(12,4) NULL,
        failure_type nvarchar(100) NULL,
        downtime_risk decimal(8,6) NULL,
        maintenance_required bit NULL,
        alert_count bigint NOT NULL CONSTRAINT DF_FactSensorReading_alert_count DEFAULT (0),
        CONSTRAINT PK_FactSensorReading PRIMARY KEY CLUSTERED (event_id),
        CONSTRAINT FK_FactSensorReading_DimMachine FOREIGN KEY (machine_id) REFERENCES star.DimMachine(machine_id),
        CONSTRAINT FK_FactSensorReading_DimDate FOREIGN KEY (date_key) REFERENCES star.DimDate(date_key),
        CONSTRAINT CK_FactSensorReading_machine_status CHECK (machine_status IN (0,1,2)),
        CONSTRAINT CK_FactSensorReading_alert_count CHECK (alert_count >= 0),
        CONSTRAINT CK_FactSensorReading_date_matches_event CHECK (date_key = CONVERT(date,event_time))
    );
    CREATE INDEX IX_FactSensorReading_machine_time
        ON star.FactSensorReading(machine_id,event_time DESC)
        INCLUDE (temperature,pressure,vibration,humidity,anomaly_flag,failure_type);
    CREATE INDEX IX_FactSensorReading_date_machine
        ON star.FactSensorReading(date_key,machine_id);
END;
GO