-- =====================================================================================
-- SILVER: validated, deduplicated, governed.
--   * Expectations enforce data contracts. Bad rows are dropped and counted in the pipeline event log.
--   * AUTO CDC keeps exactly one current row per move_id (the CRM re-sends bookings).
--   * Customer PII is masked at the table level by a Unity Catalog column mask.
-- =====================================================================================

-- Contract for a usable booking. Violations are dropped and counted per constraint.
CREATE OR REFRESH PRIVATE STREAMING TABLE moves_validated (
  CONSTRAINT move_id_present   EXPECT (move_id IS NOT NULL)                    ON VIOLATION FAIL UPDATE,
  CONSTRAINT surveyed_weight   EXPECT (est_weight_lbs > 0)                     ON VIOLATION DROP ROW,
  CONSTRAINT geocoded_distance EXPECT (distance_miles > 0)                     ON VIOLATION DROP ROW,
  CONSTRAINT move_after_book   EXPECT (requested_move_date >= to_date(booked_ts)) ON VIOLATION DROP ROW,
  CONSTRAINT known_survey_type EXPECT (survey_type IN ('in_home', 'virtual_video', 'phone'))
)
AS SELECT * EXCEPT (_rescued_data) FROM STREAM(bronze_moves);

CREATE OR REFRESH STREAMING TABLE silver_moves (
  move_id STRING NOT NULL COMMENT 'Booking identifier',
  booked_ts TIMESTAMP COMMENT 'When the customer booked',
  requested_move_date DATE COMMENT 'Scheduled move (pickup) date',
  origin_branch_id STRING COMMENT 'Branch that owns the move',
  origin_state STRING, dest_state STRING,
  customer_name STRING MASK ${catalog}.governance.mask_pii COMMENT 'PII - masked unless northstar_pii_readers',
  customer_email STRING MASK ${catalog}.governance.mask_pii COMMENT 'PII - masked unless northstar_pii_readers',
  customer_phone STRING MASK ${catalog}.governance.mask_pii COMMENT 'PII - masked unless northstar_pii_readers',
  customer_segment STRING COMMENT 'private_residential | corporate_relocation | senior_living | small_office',
  move_type STRING COMMENT 'local (<50 mi) | intrastate | interstate',
  distance_miles DOUBLE, home_size STRING,
  survey_type STRING COMMENT 'How the shipment was surveyed: in_home | virtual_video | phone',
  est_weight_lbs DOUBLE COMMENT 'Weight estimated at survey time (pounds)',
  service_level STRING COMMENT 'full_pack | partial_pack | load_only',
  stairs_flights INT, long_carry BOOLEAN, elevator BOOLEAN, piano BOOLEAN, safe BOOLEAN, fine_art BOOLEAN,
  storage_days INT, estimator_id STRING,
  _source_file STRING, _ingested_at TIMESTAMP
)
COMMENT 'One current row per booked move. Validated and deduplicated (SCD1 on move_id). PII columns masked.'
TBLPROPERTIES ('quality' = 'silver');

CREATE FLOW silver_moves_dedup AS AUTO CDC INTO silver_moves
FROM STREAM(moves_validated)
KEYS (move_id)
SEQUENCE BY _ingested_at
STORED AS SCD TYPE 1;

CREATE OR REFRESH STREAMING TABLE silver_quotes (
  CONSTRAINT quote_has_move    EXPECT (move_id IS NOT NULL)                  ON VIOLATION DROP ROW,
  CONSTRAINT priced_quote      EXPECT (quoted_price > 0)                     ON VIOLATION DROP ROW,
  CONSTRAINT cost_estimate_set EXPECT (estimator_cost_estimate > 0)          ON VIOLATION DROP ROW,
  CONSTRAINT sane_discount     EXPECT (discount_pct BETWEEN 0 AND 0.25)
)
COMMENT 'Validated quotes. Draft/zero-priced exports are dropped.'
TBLPROPERTIES ('quality' = 'silver')
AS SELECT * EXCEPT (_rescued_data) FROM STREAM(bronze_quotes);

CREATE OR REFRESH STREAMING TABLE silver_job_actuals (
  CONSTRAINT actuals_has_move  EXPECT (move_id IS NOT NULL)        ON VIOLATION DROP ROW,
  CONSTRAINT payroll_posted    EXPECT (crew_hours > 0)             ON VIOLATION DROP ROW,
  CONSTRAINT cost_posted       EXPECT (actual_cost IS NOT NULL AND actual_cost > 0) ON VIOLATION DROP ROW,
  CONSTRAINT plausible_weight  EXPECT (actual_weight_lbs BETWEEN 200 AND 60000)
)
COMMENT 'Validated post-move actuals. Rows whose payroll or AP has not posted are held back.'
TBLPROPERTIES ('quality' = 'silver')
AS SELECT * EXCEPT (_rescued_data) FROM STREAM(bronze_job_actuals);

CREATE OR REFRESH MATERIALIZED VIEW silver_fuel_index (
  CONSTRAINT plausible_diesel EXPECT (diesel_usd_gal BETWEEN 2 AND 8) ON VIOLATION DROP ROW
)
COMMENT 'Weekly diesel index (USD per gallon), one row per week.'
AS SELECT week_start, max_by(diesel_usd_gal, _ingested_at) AS diesel_usd_gal
FROM bronze_fuel_index GROUP BY week_start;

CREATE OR REFRESH MATERIALIZED VIEW dim_branches
COMMENT 'Branch master data: region, metro, labor rate, fleet.'
AS SELECT * EXCEPT (_rescued_data) FROM read_files('${raw_path}/branches', format => 'csv', header => true);

CREATE OR REFRESH MATERIALIZED VIEW dim_estimators
COMMENT 'Estimator roster by branch.'
AS SELECT * EXCEPT (_rescued_data) FROM read_files('${raw_path}/estimators', format => 'csv', header => true);
