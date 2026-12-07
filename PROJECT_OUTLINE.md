# Project outline

## Completed baseline

- Cleaned the current manufacturing CSV with pandas while preserving rejected rows and reasons: 86,362 accepted and 14,638 rejected from 101,000 inputs.
- Kept valid extreme values so later rule checks can flag them; the source anomaly_flag remains distinct from threshold alerts.
- Added an offline anomaly-detection notebook as a reference.

## Runnable local streaming package

The end-to-end local implementation is in pipeline/:

See the [architecture diagram](docs/architecture.md) for the live flow, offline cleaner, output paths, and current implementation boundaries.

- Python producer sends CSV events to Kafka topic machine_readings.
- Spark Structured Streaming parses, cleans, and validates each micro-batch.
- Spark writes accepted rows to streaming.SensorReadingStage over JDBC.
- streaming.ApplySensorReadingBatch inserts missing machine/date dimensions and accepted facts atomically, deduplicates by event_id, and clears the staged rows after commit.
- Power BI Desktop uses DirectQuery against star.vw_FactSensorReading, star.DimMachine, and star.DimDate.

The project package includes SQL setup scripts, Docker Compose services, startup and preflight scripts, the PBIP report, and a handover/troubleshooting guide. Each computer must configure its own SQL Server connection and Docker/.env credentials. Never commit Docker/.env.

The sample input is emitted at about one row per second. A complete replay of about 101,000 rows takes roughly 28 hours. Kafka and Spark checkpoints can replay or retain state; stable event IDs prevent duplicate fact rows.

## Earlier SQL dashboard prototype

The lowercase sql/ folder contains the separate RawEvent, accepted/rejected detail, threshold-violation, queue, refresh-worker, and view design. Its smoke and concurrency scripts document that prototype. It is not the SQL schema used by the current streaming package; use pipeline/SQL for the end-to-end Kafka/Spark workflow.

Recorded prototype concurrency baseline: three sessions shared a SQL Server Express database with RCSI off. A writer added 300 accepted readings, a refresh worker processed the queue, and a reader queried all four precomputed views. Insert latency was 1.24 ms at p95; the largest sampled queue backlog was 14; dashboard delay was 247 ms at p95. This short run did not fill a 500-event batch and is not a streaming throughput benchmark.

## Remaining work

1. Repeat the handover setup on another computer and verify Kafka, Spark, SQL commits, and Power BI DirectQuery there.
2. Measure ingestion rate, SQL commit latency, queue/staging behavior, and Power BI page-refresh delay at the intended machine count and event rate.
3. Define engineering thresholds and the business meanings of machine_status codes 0, 1, and 2. The current SQL sink sets alert_count to zero and does not populate threshold-violation tables.
4. If publishing to Power BI Service, configure an on-premises data gateway for local SQL Server.
5. Implement and validate the cloud path—Azure Event Hubs, Azure Stream Analytics, and Azure SQL Database—after the local pipeline is repeatable.
