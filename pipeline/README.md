# Real-Time IoT Sensor Data Pipeline

## Architecture

CSV producer → Kafka topic `machine_readings` → Spark Structured Streaming → SQL Server star warehouse and Parquet output → Power BI Desktop DirectQuery. See the [workflow diagram and current boundaries](../docs/architecture.md).

One accepted event becomes one row in star.FactSensorReading. Spark stages each micro-batch in streaming.SensorReadingStage, then calls streaming.ApplySensorReadingBatch. The stored procedure creates missing machine/date dimension rows and inserts facts in one SQL transaction, deduplicates by event_id, and removes the committed staging batch.

Threshold-rule facts are not currently generated. The SQL sink sets `alert_count` to zero. A Power BI Service streaming API helper exists in the Spark script, but active Spark `main()` does not start it; setting `POWERBI_PUSH_ENABLED` alone does not enable API push. The supported Power BI connection is SQL DirectQuery.

## Requirements and first-run setup

Requirements: Windows 10/11, Docker Desktop using Linux containers, SQL Server reachable from Docker on TCP 1433, SSMS, Power BI Desktop, and internet access for Spark's first connector download.

1. In SSMS, run SQL/00_create_database.sql in master if ManufacturingIoT does not exist.
2. Select ManufacturingIoT and run SQL/01_create_star_warehouse.sql.
3. Still in ManufacturingIoT, run SQL/create_spark_sql_sink.sql.
4. Copy Docker/.env.example to Docker/.env. Set SQLSERVER_USER to spark_sink and choose a strong SQLSERVER_PASSWORD.
5. Replace the password placeholder in SQL/02_create_sink_login.sql with the same password and run it in SSMS. This grants only the staging-table and batch-procedure permissions Spark needs.
6. Keep Docker/.env private. It is ignored by Git.

Spark in Docker reaches SQL Server on the same Windows host through host.docker.internal:1433. Power BI Desktop connects through localhost,1433. Both must point to the same instance.

Run the preflight when setting up another computer:

~~~powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\Setup-Project.ps1
~~~

It checks required files, Docker, and TCP 1433. It does not execute SQL or change SQL Server settings.

## Start, verify, and stop

Double-click Project_Docker_Menu.bat and choose 1 to start Kafka, Kafka UI, Spark master/worker, the Spark job, and the producer.

- Kafka UI: http://localhost:8081
- Spark master UI: http://localhost:8080
- Spark worker UI: http://localhost:8082

From this folder, inspect services and Spark SQL commit logs:

~~~powershell
docker compose -f Docker/docker-compose.yml ps --all
docker compose -f Docker/docker-compose.yml logs -f spark-job
~~~

Look for the iot-pipeline application and log lines like [sql] batch N: staged and committed. To verify data in SSMS, connect to localhost,1433 / ManufacturingIoT:

~~~sql
SELECT TOP (20)
    v.event_id, v.event_time, m.machine_id, d.date_key,
    v.temperature, v.vibration, v.is_anomaly
FROM star.vw_FactSensorReading AS v
JOIN star.DimMachine AS m ON m.machine_id = v.machine_id
JOIN star.DimDate AS d ON d.date_key = v.date_key
ORDER BY v.event_time DESC;
~~~

The sink clears committed rows from SensorReadingStage, so an empty staging table after a successful batch is normal. Check star.FactSensorReading or the view for persisted data.

The producer sends approximately one row per second. Replaying the 101,000-row CSV takes about 28 hours. For a shorter demo, change PRODUCER_DELAY_SECONDS in Docker/docker-compose.yml. Menu option 2 stops the Compose project while retaining state. Option 3 removes this project's Docker volumes, checkpoints, Parquet output, downloaded connector cache, containers/network, and producer image; it does not delete SQL warehouse rows or shared Docker base images.

## Power BI DirectQuery

Open PowerBI/IoTMonitoring/IoTMonitoring.pbip. The model defaults to localhost,1433 and ManufacturingIoT; on another host, update ServerName and DatabaseName under Power BI Desktop > Transform data > Manage parameters. Configure Windows credentials for that local SQL Server.

The model's machine, date, and reading tables use DirectQuery. In Desktop, select a report page and use Format page > Page refresh to enable Fixed interval; start around 10 seconds. Leave Desktop and the report page open. New rows must first be committed to the star warehouse by the running pipeline.

Status Map is a static helper with generic labels because the business meanings of codes 0, 1, and 2 are not defined. Rule/threshold tables are empty compatibility tables because the current SQL database does not have those objects; violation measures and visuals remain blank until real rule data is added. If you publish to Power BI Service, configure a gateway for the local SQL Server.

## Handover and generated files

For recipient setup and troubleshooting, see TROUBLESHOOTING_HANDOVER.md. Do not share Docker/.env. The .gitignore excludes secrets, IDE metadata, checkpoints, Spark caches/jars, Parquet output, logs, and database backups.
