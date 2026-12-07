-- Run in master if ManufacturingIoT does not exist.
IF DB_ID(N'ManufacturingIoT') IS NULL
    CREATE DATABASE ManufacturingIoT;
GO