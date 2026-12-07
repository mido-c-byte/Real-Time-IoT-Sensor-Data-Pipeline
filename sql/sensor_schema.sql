/*
Manufacturing sensor history | SQL Server and Azure SQL Database

In SSMS, select an empty user database and execute this entire file once.
Then execute dashboard_views.sql in the same database before starting ingestion.
All tables below belong to dbo. The setup commits as one transaction.

Writer contract
  1. Identify the source input before cleaning or sorting. Reuse its event_id
     on replay. Two identical CSV rows at different positions are distinct inputs.
  2. Resolve the machine, then insert RawEvent and exactly one matching detail
     in a short transaction. Insert all triggered rules before committing.
  3. Treat committed history as append-only. The dashboard trigger queues new
     raw events; the worker expects their details to be final when visible.

Foreign keys enforce classification and parentage. The writer is responsible
for detail completeness: SQL Server permits a parent row to exist by itself.
Foreign keys use NO ACTION for updates and deletes.
*/



BEGIN TRANSACTION;

-- 1. Machine registry. The source supplies the integer identifier.
CREATE TABLE dbo.Machine (
    machine_id int NOT NULL,
    CONSTRAINT PK_Machine PRIMARY KEY CLUSTERED (machine_id)
);

-- 2. Original input and provenance. A known machine can have many events.
CREATE TABLE dbo.RawEvent (
    event_id uniqueidentifier NOT NULL,  -- Stable ID supplied by simulator or importer.
    machine_id int NULL,                 -- May be unknown for a rejected input.
    source_name nvarchar(256) NOT NULL,  -- File or stream identifier.
    source_row int NULL,                 -- CSV row number (header = 1); NULL for live input.
    raw_record nvarchar(max) NOT NULL,   -- Original row or message text, before cleaning.
    received_at_utc datetime2(3) NOT NULL
        CONSTRAINT DF_RawEvent_received DEFAULT SYSUTCDATETIME(),
    outcome varchar(8) NOT NULL,

    CONSTRAINT PK_RawEvent PRIMARY KEY CLUSTERED (event_id),
    CONSTRAINT FK_RawEvent_Machine FOREIGN KEY (machine_id)
        REFERENCES dbo.Machine (machine_id),
    CONSTRAINT CK_RawEvent_outcome CHECK (outcome IN ('accepted', 'rejected')),
    CONSTRAINT CK_RawEvent_accepted_machine CHECK (outcome <> 'accepted' OR machine_id IS NOT NULL),
    -- Target for the detail tables' classification-aware foreign keys.
    CONSTRAINT UQ_RawEvent_event_outcome UNIQUE (event_id, outcome)
);

-- Look up a machine's event IDs without reading its raw payloads.
CREATE INDEX IX_RawEvent_machine ON dbo.RawEvent (machine_id, event_id);

-- 3. Typed measurements. One row per accepted event. NULL means unavailable.
-- datetime2(3) stores milliseconds and has no time-zone offset. The writer
-- must define how source times map to a common time basis before live replay.
-- decimal(12,4) stores 8 integer and 4 fractional digits. Operating limits
-- belong to alert rules so valid extreme readings stay in history.
CREATE TABLE dbo.SensorReading (
    event_id uniqueidentifier NOT NULL,
    outcome varchar(8) NOT NULL CONSTRAINT DF_SensorReading_outcome DEFAULT 'accepted',
    event_time datetime2(3) NOT NULL,      -- Drives latest status and minute buckets.
    source_timestamp datetime2(3) NULL,    -- Timestamp supplied by the source, if available.
    temperature decimal(12,4) NOT NULL,
    pressure decimal(12,4) NOT NULL,
    vibration decimal(12,4) NOT NULL,
    machine_status smallint NOT NULL,      -- Original numeric status code.
    humidity decimal(12,4) NULL,
    energy_consumption decimal(12,4) NULL,
    anomaly_flag bit NULL,                 -- Source label, independent of threshold rules.
    predicted_remaining_life decimal(12,4) NULL,
    failure_type nvarchar(100) NULL,       -- Cleaned source label.
    downtime_risk decimal(8,6) NULL,       -- Source score with six fractional digits.
    maintenance_required bit NULL,         -- Normalized source flag.

    CONSTRAINT PK_SensorReading PRIMARY KEY NONCLUSTERED (event_id),
    CONSTRAINT CK_SensorReading_outcome CHECK (outcome = 'accepted'),
    CONSTRAINT CK_SensorReading_status CHECK (machine_status IN (0, 1, 2)),
    CONSTRAINT FK_SensorReading_RawEvent FOREIGN KEY (event_id, outcome)
        REFERENCES dbo.RawEvent (event_id, outcome)
);

-- Cluster history by event time for range queries. The separate primary key
-- serves event-ID lookups by the dashboard worker and threshold violations.
CREATE CLUSTERED INDEX IX_SensorReading_time ON dbo.SensorReading (event_time, event_id);

-- 4. One row per triggered rule; an accepted reading may trigger zero or more.
CREATE TABLE dbo.ThresholdViolation (
    event_id uniqueidentifier NOT NULL,
    rule_code varchar(64) NOT NULL,        -- Stable identifier of the triggered rule.
    metric_name varchar(32) NOT NULL,      -- Measurement the writer evaluated.
    observed_value decimal(12,4) NOT NULL,
    limit_value decimal(12,4) NOT NULL,    -- Limit in effect when the rule triggered.

    CONSTRAINT PK_ThresholdViolation PRIMARY KEY CLUSTERED (event_id, rule_code),
    CONSTRAINT FK_ThresholdViolation_SensorReading FOREIGN KEY (event_id)
        REFERENCES dbo.SensorReading (event_id)
);

-- 5. One diagnostic row per rejected input. Join RawEvent to recover its text.
CREATE TABLE dbo.RejectedReading (
    event_id uniqueidentifier NOT NULL,
    outcome varchar(8) NOT NULL CONSTRAINT DF_RejectedReading_outcome DEFAULT 'rejected',
    reason nvarchar(1000) NOT NULL,        -- May include several reasons from the cleaner.

    CONSTRAINT PK_RejectedReading PRIMARY KEY CLUSTERED (event_id),
    CONSTRAINT CK_RejectedReading_outcome CHECK (outcome = 'rejected'),
    CONSTRAINT FK_RejectedReading_RawEvent FOREIGN KEY (event_id, outcome)
        REFERENCES dbo.RawEvent (event_id, outcome)
);

COMMIT TRANSACTION;
