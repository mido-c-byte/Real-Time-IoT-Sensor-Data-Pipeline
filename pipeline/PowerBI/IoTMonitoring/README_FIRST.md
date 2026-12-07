# Industrial Machine Monitoring - Power BI Project

## Open and connect
1. Open IoTMonitoring.pbip in Power BI Desktop.
2. The SQL connection defaults to ServerName = localhost,1433 and DatabaseName = ManufacturingIoT.
   If your SQL Server uses a different address, change these in Home > Transform data >
   Manage parameters.
3. On the first connection, choose Windows credentials for your local SQL Server.
4. Select Close & Apply, then confirm the report visuals can query the database.

## DirectQuery tables
These tables query SQL Server when visuals request data:

- dw DimMachine reads star.DimMachine
- dw DimDate reads star.DimDate
- dw FactSensorReading reads star.vw_FactSensorReading

Their Power Query steps only select columns, keeping the SQL queries foldable for DirectQuery.
Keys retain SQL types: machine_id is integer and date_key is date.

The semantic model keeps its dw table names so existing report visuals stay bound. Status Map,
DimRule, and FactThresholdViolation are small static/import helper tables. The current database
does not contain rule or threshold-violation objects, so the two violation measures stay blank.
The streaming.SensorReadingStage table is not a reporting source.

## Automatic page refresh in Desktop
1. Open the report page you want to keep current.
2. Select the page canvas, then open Format page > Page refresh.
3. Turn Page refresh on, choose Fixed interval, and start with 10 seconds.
4. Keep Power BI Desktop, SQL Server, and the data-producing pipeline running.

Each refresh asks SQL Server for current values. Faster intervals send more visual queries to
SQL Server. Power BI Desktop must remain open on the report page.

## Measure meanings
- Anomaly Count and Anomaly Rate use star.vw_FactSensorReading.is_anomaly. The view marks a
  row when anomaly_flag = 1 or when a non-null failure_type is not Normal.
- Source Anomaly Flag Count uses the dataset's anomaly_flag alone. It is separate from the
  derived anomaly classification and from threshold violations.
- Violation Count and Machines With Violations are blank while the database has no
  threshold-violation fact table; the model does not infer rule violations from flags or alert_count.

## Status and visual assumptions
- The SQL fact permits machine_status codes 0, 1, and 2. Their business meanings are not
  encoded in the database, so Status Map uses generic labels until you define them.
- Temperature, vibration, and downtime-risk colors use relative percentile thresholds.
  Replace them with engineering limits once approved.
- event_time is the reading time. source_timestamp is in SQL but is not loaded to the model.
