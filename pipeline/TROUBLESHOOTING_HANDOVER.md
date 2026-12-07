# IoT Sensor Pipeline — Setup and Troubleshooting Handover

## What runs

CSV file → Python producer → Kafka topic machine_readings → Spark Structured Streaming → SQL staging table → transactional SQL sink → star warehouse → Power BI Desktop DirectQuery.

- Producer: Producer/producer.py reads Data/smart_manufacturing_data_dirty.csv.
- Kafka broker: Windows host scripts use 127.0.0.1:9092; Docker containers use kafka:29092.
- Kafka UI: http://localhost:8081.
- Spark cleaner and SQL sink: Docker/spark-apps/stream_clean.py.
- Spark master UI: http://localhost:8080. Worker UI: http://localhost:8082.
- SQL warehouse: ManufacturingIoT, star.DimMachine, star.DimDate, star.FactSensorReading, star.vw_FactSensorReading, and streaming.SensorReadingStage.
- Power BI project: PowerBI/IoTMonitoring/IoTMonitoring.pbip. Its machine, date, and reading tables use DirectQuery.

Each fact row represents one accepted event. event_id is deterministic; retries and replays do not create duplicate facts. The sink currently sets alert_count to zero and does not create threshold-rule fact rows.

## Set up on another Windows computer

Install Docker Desktop with Linux containers, SQL Server Database Engine, SSMS, and Power BI Desktop. The recipient needs internet access for the initial Spark connector download.

### Create the warehouse

1. In SSMS, connect to the chosen SQL Server instance. Configure it for TCP 1433 so Docker can reach it.
2. If ManufacturingIoT does not exist, run SQL/00_create_database.sql in master.
3. Select ManufacturingIoT and run SQL/01_create_star_warehouse.sql.
4. Still in ManufacturingIoT, run SQL/create_spark_sql_sink.sql.
5. Copy Docker/.env.example to Docker/.env. Set SQLSERVER_USER to spark_sink and choose a strong SQLSERVER_PASSWORD.
6. Replace the password placeholder in SQL/02_create_sink_login.sql with that same password and run the script in SSMS. It grants only staging-table SELECT/INSERT and batch-procedure EXECUTE.

### Configure and launch Docker

1. For SQL Server on the same computer as Docker, keep the JDBC host as host.docker.internal:1433. If SQL Server is on another computer, use that computer's network name or IP and allow TCP 1433 through its firewall.
2. `POWERBI_PUSH_ENABLED` is currently unused by active Spark `main()`; setting it does not turn on Power BI API push. The supported report path is SQL DirectQuery.
3. Run Setup-Project.ps1 as a preflight, then double-click Project_Docker_Menu.bat and choose 1.

Never send Docker/.env. It contains machine-specific SQL credentials and may contain a private API URL. The repository includes only Docker/.env.example.

### Point Power BI to the recipient's SQL Server

Open PowerBI/IoTMonitoring/IoTMonitoring.pbip. The model defaults to ServerName localhost,1433 and DatabaseName ManufacturingIoT. If SQL Server is on a different computer, change the parameters via Home > Transform data > Manage parameters. Configure the SQL Server credentials and select Close & Apply.

For Desktop automatic refresh, select the report page, then Format page > Page refresh > On > Fixed interval. Start with 10 seconds. Keep Power BI Desktop and the SQL Server available. If publishing to Power BI Service, configure an on-premises data gateway; use exactly the same server and database names as the PBIP connection.

## Verify that Spark committed data

From the pipeline folder, run:

~~~powershell
docker compose -f Docker/docker-compose.yml ps --all
docker compose -f Docker/docker-compose.yml logs -f spark-job
~~~

The Spark UI should list iot-pipeline as a running application. Look for [sql] batch N: staged and committed in the spark-job log.

In SSMS, connect to the same SQL Server instance and database and run:

~~~sql
SELECT TOP (20)
    v.event_id, v.event_time, m.machine_id, d.date_key,
    v.temperature, v.vibration, v.is_anomaly
FROM star.vw_FactSensorReading AS v
JOIN star.DimMachine AS m ON m.machine_id = v.machine_id
JOIN star.DimDate AS d ON d.date_key = v.date_key
ORDER BY v.event_time DESC;
~~~

The sink clears committed events from streaming.SensorReadingStage, so that table may be empty after a successful batch. Persisted readings are in star.FactSensorReading and star.vw_FactSensorReading. Compare COUNT_BIG(*) before and after a short run if you need to see progress; replayed event_ids are deduplicated.

## Troubleshooting

### Kafka UI has no new messages
Check that Kafka is healthy and the producer is running. Inspect topic machine_readings. Use 127.0.0.1:9092 from Windows and kafka:29092 from a container; Kafka UI's port 8081 is not the broker port. Live Mode shows arriving messages, while an offset seek is needed to inspect older retained messages.

### Spark UI says Running Applications (0)
A live Spark master and worker do not prove that the streaming app started. Run docker compose -f Docker/docker-compose.yml ps --all and check spark-job logs. The first Spark launch downloads Kafka and SQL JDBC connector packages; retry after network access is available if Maven download failed.

### Spark is running but SQL rows do not change
Check Docker/.env and verify SQLSERVER_JDBC_URL, SQLSERVER_USER, and SQLSERVER_PASSWORD. From Docker, SQL Server on the same host is reached at host.docker.internal:1433. Confirm TCP 1433 is listening and the login can write to the staging table and execute the batch procedure. Look for SQL exceptions in spark-job logs.

### SSMS says Invalid object name
Verify both the server instance and database. A database name alone does not identify a SQL Server instance. For a local host configured on TCP 1433, Power BI uses localhost,1433 and Docker uses host.docker.internal:1433. Run the setup scripts on the same instance used by the pipeline.

### Power BI shows stale or blank data
Confirm that the PBIP parameters point to the SQL instance/database that contains star.vw_FactSensorReading. Verify that Spark logs show committed batches and the SSMS join above returns rows. DirectQuery asks SQL for data when visuals query; it does not start Kafka/Spark. Rule/threshold visuals remain blank because the current database does not contain those tables.

## Stop and share

Menu option 2 stops the Compose project and retains Kafka/checkpoint state. Option 3 removes this project's Docker volumes, Spark checkpoints, Parquet output, downloaded connector cache, containers/network, and producer image; it does not delete SQL warehouse rows or shared Docker base images.

Share source code, SQL scripts, the CSV, PBIP report folder, and documentation. Exclude Docker/.env, SQL backups, Docker/ivy-cache, Docker/spark-jars, Checkpoints, Data/parquet, logs, .idea, Python __pycache__, and unrelated generated output. Every recipient creates and configures their own Docker/.env.
