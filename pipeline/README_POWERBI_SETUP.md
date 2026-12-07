# Power BI Desktop setup

Open PowerBI/IoTMonitoring/IoTMonitoring.pbip in Power BI Desktop. This is the PBIP project; there is no PBIX file in this package.

The report connects to SQL Server DirectQuery. Its defaults are ServerName = localhost,1433 and DatabaseName = ManufacturingIoT. If SQL Server runs on another machine, change those values through Home > Transform data > Manage parameters. Set credentials for that SQL Server, then select Close & Apply.

For automatic refresh while the report is open in Desktop, select a report page, open Format page > Page refresh, enable it, and choose Fixed interval. Start with 10 seconds and reduce the interval only if the SQL Server handles the visual query load comfortably.

The report reads committed SQL warehouse rows. Kafka and Spark must be running to produce new rows. The Power BI Service streaming API is optional and is separate from this Desktop DirectQuery model. To publish DirectQuery against a local SQL Server, configure an on-premises data gateway and keep the SQL host and gateway available.
