-- Replace workspace.iot_portfolio with your actual catalog and schema.
-- KPI dataset
SELECT count(*) AS readings, count(DISTINCT device_id) AS devices,
       count_if(severity='Critical') AS critical_events,
       count_if(severity='Warning') AS warning_events
FROM workspace.iot_portfolio.silver_telemetry;
-- Five-minute trend dataset
SELECT * FROM workspace.iot_portfolio.gold_device_windows ORDER BY window_start, device_id;
-- Alert detail dataset
SELECT event_ts, device_id, temperature, vibration, pressure, severity
FROM workspace.iot_portfolio.gold_alerts ORDER BY event_ts DESC;
-- Ingestion quality
SELECT (SELECT count(*) FROM workspace.iot_portfolio.bronze_telemetry) AS raw,
       (SELECT count(*) FROM workspace.iot_portfolio.silver_telemetry) AS valid,
       (SELECT count(*) FROM workspace.iot_portfolio.quarantine) AS rejected,
       raw-valid-rejected AS duplicates;
