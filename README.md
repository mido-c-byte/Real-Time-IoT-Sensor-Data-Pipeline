# Real-Time IoT Sensor Data Pipeline

This repository contains an offline CSV cleaning workflow and a runnable local Kafka–Spark–SQL Server–Power BI pipeline. The supported runtime is in `pipeline/`; root `sql/` and root Docker files are earlier experiments.

## Current end-to-end pipeline

The runnable package is in the [pipeline folder](pipeline/README.md):

CSV producer → Kafka → Spark Structured Streaming → SQL staging → transactional star-warehouse load → Power BI DirectQuery.

See the [workflow diagram and current implementation boundaries](docs/architecture.md).

The accepted-event warehouse is under SQL Server schema star. Spark first appends accepted events to streaming.SensorReadingStage, then calls streaming.ApplySensorReadingBatch to insert dimensions and facts in one transaction. The procedure clears the staged batch after commit.

### Quick start on Windows

Requirements: Docker Desktop, SQL Server Database Engine with TCP 1433 enabled, SSMS, and Power BI Desktop.

1. In SSMS, run pipeline/SQL/00_create_database.sql in master if ManufacturingIoT does not exist.
2. Select ManufacturingIoT and run pipeline/SQL/01_create_star_warehouse.sql, then pipeline/SQL/create_spark_sql_sink.sql.
3. Copy pipeline/Docker/.env.example to pipeline/Docker/.env. Set SQLSERVER_USER to spark_sink and choose a strong SQLSERVER_PASSWORD. Never commit or share .env.
4. Replace the password placeholder in pipeline/SQL/02_create_sink_login.sql with that same password and run the script in SSMS.
5. Run the preflight from PowerShell:

~~~powershell
cd pipeline
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\Setup-Project.ps1
~~~

6. Double-click pipeline/Project_Docker_Menu.bat and choose option 1.
7. Follow pipeline/README.md to check Spark logs and SQL rows. Open the Power BI project at pipeline/PowerBI/IoTMonitoring/IoTMonitoring.pbip.

Spark runs inside Docker and reaches SQL Server on the same Windows computer at host.docker.internal:1433. Power BI Desktop connects from Windows at localhost,1433. Both addresses must target the same SQL Server instance.

The sample producer sends about one row per second. Replaying the 101,000-row file can take about 28 hours. For a short demonstration, adjust PRODUCER_DELAY_SECONDS in pipeline/Docker/docker-compose.yml.

## Offline data work

The pandas cleaner processed 101,000 source rows: 86,362 accepted and 14,638 rejected with row-level reasons. Run it from the repository root:

~~~powershell
python cleaning.py smart_manufacturing_data_dirty.csv --output-dir cleaned
~~~

If pandas is not installed, install the offline cleaner dependency with `python -m pip install -r requirements-offline.txt`.

The offline anomaly-detection notebook is a separate reference. The streaming package uses its own Spark cleaner; see pipeline/Docker/spark-apps/stream_clean.py.

## SQL prototype files

The lowercase `sql/` folder contains the earlier RawEvent/dashboard-queue schema and test scripts. It is separate from the current pipeline. The root `Dockerfile`, `docker-compose.yml`, `compose.spark.yml`, and `requirements.txt` are also legacy experiments. Use `pipeline/Project_Docker_Menu.bat` and `pipeline/SQL` for the runnable star-warehouse pipeline.

For setup, troubleshooting, and handoff details, see [the full handover guide](pipeline/TROUBLESHOOTING_HANDOVER.md) and [the project outline](PROJECT_OUTLINE.md).
