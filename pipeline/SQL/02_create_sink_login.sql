-- Run once in SSMS after SQL/create_spark_sql_sink.sql.
-- Replace the password placeholder with a strong password.
-- Put the same password in Docker/.env as SQLSERVER_PASSWORD.
USE master;
GO

IF SUSER_ID(N'spark_sink') IS NULL
BEGIN
    CREATE LOGIN [spark_sink]
        WITH PASSWORD = N'REPLACE_WITH_A_LONG_UNIQUE_PASSWORD',
             CHECK_POLICY = ON,
             CHECK_EXPIRATION = OFF;
END
ELSE
BEGIN
    PRINT 'Login spark_sink already exists. Ensure Docker/.env uses its current password.';
END;
GO

USE ManufacturingIoT;
GO

IF DB_NAME() <> N'ManufacturingIoT'
    THROW 51020, 'Select ManufacturingIoT before granting sink permissions.', 1;
GO

IF DATABASE_PRINCIPAL_ID(N'spark_sink') IS NULL
    CREATE USER [spark_sink] FOR LOGIN [spark_sink];
GO

GRANT SELECT, INSERT ON OBJECT::streaming.SensorReadingStage TO [spark_sink];
GRANT EXECUTE ON OBJECT::streaming.ApplySensorReadingBatch TO [spark_sink];
GO
