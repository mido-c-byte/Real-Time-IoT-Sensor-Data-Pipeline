-- Optional conversion for a database containing the earlier dw model.
-- Run after create_star_schema.sql with warehouse ingestion paused.
-- Source readings are append-only. A rerun also refreshes counts for new alerts.
SET XACT_ABORT ON;
BEGIN TRANSACTION;
INSERT star.DimMachine(machine_id)
SELECT machine_id FROM dw.DimMachine
EXCEPT SELECT machine_id FROM star.DimMachine;

INSERT star.DimDate(date_key)
SELECT date_key FROM dw.DimDate
EXCEPT SELECT date_key FROM star.DimDate;

SELECT event_id, COUNT_BIG(*) AS alert_count
INTO #star_alert_counts
FROM dw.FactThresholdViolation
GROUP BY event_id;

INSERT star.FactSensorReading (
    event_id, machine_id, date_key, event_time, source_timestamp,
    temperature, pressure, vibration, machine_status, humidity, energy_consumption,
    anomaly_flag, predicted_remaining_life, failure_type, downtime_risk, maintenance_required, alert_count
)
SELECT r.event_id, r.machine_id, r.date_key, r.event_time, r.source_timestamp,
       r.temperature, r.pressure, r.vibration, r.machine_status, r.humidity, r.energy_consumption,
       r.anomaly_flag, r.predicted_remaining_life, r.failure_type, r.downtime_risk, r.maintenance_required,
       COALESCE(a.alert_count, 0)
FROM dw.FactSensorReading AS r
LEFT JOIN #star_alert_counts AS a ON a.event_id = r.event_id
WHERE NOT EXISTS (SELECT 1 FROM star.FactSensorReading AS s WHERE s.event_id = r.event_id);

UPDATE s SET alert_count = COALESCE(a.alert_count, 0)
FROM star.FactSensorReading AS s
JOIN dw.FactSensorReading AS r ON r.event_id = s.event_id
LEFT JOIN #star_alert_counts AS a ON a.event_id = s.event_id
WHERE s.alert_count <> COALESCE(a.alert_count, 0);

DROP TABLE #star_alert_counts;
COMMIT;
