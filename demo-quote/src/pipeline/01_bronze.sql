-- =====================================================================================
-- BRONZE: land every source-system extract as-is with Auto Loader (incremental, exactly-once).
-- New files dropped into the landing volume are picked up on the next pipeline update.
-- Lineage columns (_source_file, _ingested_at) let any row be traced back to its file.
-- =====================================================================================

CREATE OR REFRESH STREAMING TABLE bronze_moves
COMMENT 'Raw booked-move records from the booking CRM (JSON lines). Contains customer PII; not shared beyond data engineering.'
TBLPROPERTIES ('quality' = 'bronze')
AS SELECT *, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at
FROM STREAM read_files(
  '${raw_path}/moves',
  format => 'json',
  schemaHints => 'move_id STRING, booked_ts TIMESTAMP, requested_move_date DATE, distance_miles DOUBLE, est_weight_lbs DOUBLE, stairs_flights INT, storage_days INT, long_carry BOOLEAN, elevator BOOLEAN, piano BOOLEAN, safe BOOLEAN, fine_art BOOLEAN'
);

CREATE OR REFRESH STREAMING TABLE bronze_quotes
COMMENT 'Raw quotes from the estimating tool (JSON lines).'
TBLPROPERTIES ('quality' = 'bronze')
AS SELECT *, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at
FROM STREAM read_files(
  '${raw_path}/quotes',
  format => 'json',
  schemaHints => 'quote_id STRING, move_id STRING, quote_ts TIMESTAMP, estimator_cost_estimate DOUBLE, discount_pct DOUBLE, quoted_price DOUBLE'
);

CREATE OR REFRESH STREAMING TABLE bronze_job_actuals
COMMENT 'Raw post-move actuals from dispatch, payroll and AP (CSV).'
TBLPROPERTIES ('quality' = 'bronze')
AS SELECT *, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at
FROM STREAM read_files(
  '${raw_path}/job_actuals',
  format => 'csv', header => true,
  schemaHints => 'move_id STRING, completed_date DATE, actual_weight_lbs DOUBLE, crew_size INT, crew_hours DOUBLE, truck_days DOUBLE, fuel_cost DOUBLE, packing_materials_cost DOUBLE, accessorial_cost DOUBLE, claims_cost DOUBLE, labor_cost DOUBLE, actual_cost DOUBLE, invoice_amount DOUBLE'
);

CREATE OR REFRESH STREAMING TABLE bronze_fuel_index
COMMENT 'Weekly diesel price index from the fuel-card provider (CSV).'
TBLPROPERTIES ('quality' = 'bronze')
AS SELECT *, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at
FROM STREAM read_files('${raw_path}/fuel_index', format => 'csv', header => true,
  schemaHints => 'week_start DATE, diesel_usd_gal DOUBLE');
