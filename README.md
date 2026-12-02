# Industrial IoT Equipment Telemetry & Anomaly Detection

This project demonstrates triggered streaming ingestion, data quality, equipment state monitoring and rule-based anomaly detection. All telemetry is synthetic. No machine learning model or live physical sensor is used.

## Run locally (Python 3, no dependencies)

1. `python generate.py` creates six newline-delimited JSON batches in `data/`.
2. `python run_local.py` ingests the files into SQLite, rejects invalid readings, deduplicates event IDs, labels anomalies, verifies totals and writes `index.html` and `results.json`.
3. Open `index.html` in a browser. Press Play replay, select equipment or move the time slider. The replay simulates time; it does not connect to a live cloud database.
4. Run `python run_local.py` again. The batch ledger prevents repeat ingestion. To reset the local demo, delete `telemetry.sqlite` and rerun.

Expected counts: 7,500 raw events, 7,200 unique valid readings, 180 duplicates, 120 rejected readings, 129 critical and 6 warning events. The six batches represent 24 devices monitored for 300 simulated minutes. Each event has a stable ID. Critical = temperature >= 90 C AND vibration >= 7 mm/s; warning = temperature >= 85 C OR vibration >= 5 mm/s (when not critical). These are demonstration rules, not engineering safety thresholds.

## Native Databricks deployment

1. Create a Databricks Free Edition workspace at https://www.databricks.com/learn/free-edition or use an authorized workspace. Choose a writable Unity Catalog catalog; the default `workspace` may need changing. Ensure permission to create a schema, managed volume and managed tables.
2. Import `01_databricks_notebook.py` as a Python notebook. Select serverless compute and set the catalog and schema widgets.
3. Run the first cell to create the volume; in Catalog Explorer upload only `data/batch_01.json` and `data/batch_02.json` into the printed `/Volumes/.../input` directory.
4. Run remaining cells. Auto Loader and Structured Streaming use an AvailableNow trigger, which processes available files and stops. Expect 2,500 raw, 2,400 unique, 60 duplicate and 40 rejected rows.
5. Upload the remaining four files under their original names; run from the streaming cell onward. Expect 7,500 raw, 7,200 unique, 180 duplicate and 120 rejected. Rerun without uploading files and confirm counts remain unchanged. Keep the checkpoint directory. Do not overwrite input files.
6. Create a Databricks AI/BI dashboard from the SQL snippets in `dashboard_queries.sql` (substitute your catalog and schema). Use a SQL warehouse if available. Build KPI cards, device/time filters, trend chart and severity table. Set scheduled refresh or run the notebook manually after each new batch. Native dashboard publication is not performed here.

Architecture: JSON file arrival -> Auto Loader / checkpointed Structured Streaming (AvailableNow) -> Bronze Delta -> PySpark range checks and event-ID deduplication -> Silver Delta and quarantine -> 5-minute Gold aggregates and alert events. The Bronze ingest is incremental; Silver/Gold are recomputed from Bronze in this small reproducible demo. Do not claim continuous streaming, incremental Delta MERGE, or predictive ML. For production extension, use separate streaming downstream jobs and idempotent Delta MERGE, event-time watermarking, sensor registry and operational alert delivery.

Local generator and SQLite reference pipeline have been executed and rerun. Native Databricks execution requires a workspace and has not been verified. Notebook syntax is checked, not cloud execution. Use resume claims after native execution and validation. Dashboard data is synthetic, and no public hosting has been configured.

References:
- https://docs.databricks.com/aws/en/structured-streaming/tutorial
- https://docs.databricks.com/aws/en/compute/serverless/streaming
- https://docs.databricks.com/aws/en/structured-streaming/checkpoints
