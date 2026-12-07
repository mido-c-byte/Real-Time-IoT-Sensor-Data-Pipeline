# Pipeline architecture

This diagram describes the implemented local pipeline. It distinguishes the streaming path from offline CSV cleaning and calls out features that remain planned.

```mermaid
flowchart LR
    CSV[Manufacturing sensor CSV] --> Producer[Python producer<br/>stable event_id]
    Producer -->|machine_readings| Kafka[(Kafka)]
    Kafka --> Spark[Spark Structured Streaming<br/>clean, cast, deduplicate]
    Spark -->|accepted micro-batch| Stage[(SQL Server<br/>streaming.SensorReadingStage)]
    Stage --> Proc[streaming.ApplySensorReadingBatch<br/>single SQL transaction]
    Proc --> Machine[(star.DimMachine)]
    Proc --> Date[(star.DimDate)]
    Proc --> Fact[(star.FactSensorReading)]
    Fact --> View[star.vw_FactSensorReading]
    View -->|DirectQuery| PBI[Power BI Desktop]
    Spark -->|cleaned events| Events[(Parquet events)]
    Spark -->|per-machine daily windows| Aggregate[(Parquet aggregates)]
    Offline[Separate pandas CSV cleaner] -.->|accepted and rejected files| OfflineFiles[(cleaned output)]
    AlertGap[Threshold evaluation and violation persistence<br/>not implemented in live sink]
```

## Runtime behavior

- The producer reads the source CSV and publishes records to Kafka topic `machine_readings`.
- Spark reads Kafka in micro-batches, with a five-second trigger and a cap of 500 Kafka offsets per batch. It casts fields, applies streaming validation, and deduplicates events using stable `event_id` values.
- Accepted rows are written to SQL staging. Spark invokes `streaming.ApplySensorReadingBatch`, which ensures machine/date dimensions exist, inserts one fact row per accepted event, deduplicates retries by `event_id`, and removes the staged batch within a transaction.
- Spark separately writes cleaned event records and per-machine daily event-time aggregates to Parquet. Producer delay, Spark trigger, and Kafka batch cap affect throughput.
- Power BI Desktop reads `star.vw_FactSensorReading` with DirectQuery. It queries committed warehouse data; it does not consume Kafka or run Spark. Page refresh controls how often open report visuals requery SQL Server.
- Root `cleaning.py` is an offline batch cleaner, separate from the live Kafka path.

## Current boundaries

- The SQL sink does not evaluate threshold rules or insert threshold-violation facts. `alert_count` is zero; related Power BI compatibility tables/measures have no live rule data.
- Rejected streaming records are not currently persisted to a SQL quarantine table. The offline pandas cleaner writes rejected rows with reasons.
- A Power BI Service streaming API helper exists in the Spark script, but the active `main()` does not start a query that invokes it. Setting `POWERBI_PUSH_ENABLED` alone does not enable API push. The supported Power BI path is SQL Server DirectQuery.
- The runnable target is local SQL Server. Azure SQL migration is a future deployment step.
- Offline cleaner counts (101,000 input, 86,362 accepted, 14,638 rejected) describe the supplied CSV batch, not live throughput.

## Related guides

- [Root setup and overview](../README.md)
- [Pipeline run and verification guide](../pipeline/README.md)
- [Power BI setup](../pipeline/README_POWERBI_SETUP.md)
- [Setup and troubleshooting handover](../pipeline/TROUBLESHOOTING_HANDOVER.md)
