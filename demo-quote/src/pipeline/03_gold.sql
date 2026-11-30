-- =====================================================================================
-- GOLD: business-ready tables for analytics, ML, Genie and the app. No PII.
-- Region row filter applied so regional managers only see their own region.
-- =====================================================================================

-- Quote-time view of every booked move (features known when the quote is written + diesel that week).
CREATE TEMPORARY VIEW quote_context AS
SELECT
  m.move_id, q.quote_id, m.booked_ts, to_date(q.quote_ts) AS quote_date, m.requested_move_date,
  m.origin_branch_id AS branch_id, b.branch_name, b.region, CAST(b.labor_rate_hr AS DOUBLE) AS branch_labor_rate_hr,
  m.customer_segment, m.move_type, m.distance_miles, m.home_size, m.survey_type, m.est_weight_lbs, m.service_level,
  m.stairs_flights, m.long_carry, m.elevator, m.piano, m.safe, m.fine_art, m.storage_days,
  m.estimator_id, q.quote_type, q.discount_pct, q.estimator_cost_estimate, q.quoted_price,
  f.diesel_usd_gal AS diesel_at_quote
FROM silver_moves m
JOIN silver_quotes q ON q.move_id = m.move_id
JOIN dim_branches b ON b.branch_id = m.origin_branch_id
LEFT JOIN silver_fuel_index f ON f.week_start = date_trunc('WEEK', q.quote_ts);

CREATE OR REFRESH MATERIALIZED VIEW gold_move_economics (
  move_id STRING, quote_id STRING, booked_ts TIMESTAMP, quote_date DATE, requested_move_date DATE,
  completed_date DATE COMMENT 'Date the move was delivered',
  branch_id STRING, branch_name STRING, region STRING, branch_labor_rate_hr DOUBLE,
  customer_segment STRING, move_type STRING, distance_miles DOUBLE, home_size STRING, survey_type STRING,
  est_weight_lbs DOUBLE COMMENT 'Surveyed weight at quote time', service_level STRING,
  stairs_flights INT, long_carry BOOLEAN, elevator BOOLEAN, piano BOOLEAN, safe BOOLEAN, fine_art BOOLEAN, storage_days INT,
  estimator_id STRING, quote_type STRING COMMENT 'binding | not_to_exceed', discount_pct DOUBLE,
  estimator_cost_estimate DOUBLE COMMENT 'Cost to serve the estimator planned (USD)',
  quoted_price DOUBLE COMMENT 'Price quoted to the customer (USD)', diesel_at_quote DOUBLE,
  actual_weight_lbs DOUBLE, crew_hours DOUBLE, truck_days DOUBLE,
  labor_cost DOUBLE, fuel_cost DOUBLE, packing_materials_cost DOUBLE, accessorial_cost DOUBLE, claims_cost DOUBLE,
  actual_cost DOUBLE COMMENT 'Actual cost to serve (USD)',
  invoice_amount DOUBLE COMMENT 'Revenue billed (USD)',
  gross_margin DOUBLE COMMENT 'invoice_amount - actual_cost (USD)',
  gross_margin_pct DOUBLE COMMENT 'gross_margin / invoice_amount',
  weight_variance_pct DOUBLE COMMENT '(actual - surveyed weight) / surveyed weight',
  cost_overrun DOUBLE COMMENT 'actual_cost - estimator_cost_estimate (USD, can be negative)',
  margin_leakage DOUBLE COMMENT 'Cost overrun above the estimate, floored at 0 (USD). The KPI pricing is accountable for.',
  is_under_quoted BOOLEAN COMMENT 'Actual cost exceeded the estimate by more than 10%'
)
WITH ROW FILTER ${catalog}.governance.region_filter ON (region)
COMMENT 'One row per completed move: what was quoted vs what it cost. The single source of truth for quote accuracy and margin leakage.'
TBLPROPERTIES ('quality' = 'gold')
AS SELECT
  c.move_id, c.quote_id, c.booked_ts, c.quote_date, c.requested_move_date, a.completed_date,
  c.branch_id, c.branch_name, c.region, c.branch_labor_rate_hr,
  c.customer_segment, c.move_type, c.distance_miles, c.home_size, c.survey_type, c.est_weight_lbs, c.service_level,
  c.stairs_flights, c.long_carry, c.elevator, c.piano, c.safe, c.fine_art, c.storage_days,
  c.estimator_id, c.quote_type, c.discount_pct, c.estimator_cost_estimate, c.quoted_price, c.diesel_at_quote,
  a.actual_weight_lbs, a.crew_hours, a.truck_days,
  a.labor_cost, a.fuel_cost, a.packing_materials_cost, a.accessorial_cost, a.claims_cost,
  a.actual_cost, a.invoice_amount,
  a.invoice_amount - a.actual_cost                                     AS gross_margin,
  (a.invoice_amount - a.actual_cost) / a.invoice_amount                AS gross_margin_pct,
  (a.actual_weight_lbs - c.est_weight_lbs) / c.est_weight_lbs           AS weight_variance_pct,
  a.actual_cost - c.estimator_cost_estimate                            AS cost_overrun,
  greatest(a.actual_cost - c.estimator_cost_estimate, 0)               AS margin_leakage,
  a.actual_cost > c.estimator_cost_estimate * 1.10                     AS is_under_quoted
FROM quote_context c
JOIN silver_job_actuals a ON a.move_id = c.move_id;

-- Quotes for moves that have not happened yet: what pricing can still act on.
CREATE OR REFRESH MATERIALIZED VIEW gold_open_quotes
WITH ROW FILTER ${catalog}.governance.region_filter ON (region)
COMMENT 'Booked moves with a future move date and no actuals yet. Scored daily by the cost-to-serve model.'
TBLPROPERTIES ('quality' = 'gold')
AS SELECT c.*
FROM quote_context c
LEFT ANTI JOIN silver_job_actuals a ON a.move_id = c.move_id
WHERE c.requested_move_date > (SELECT max(completed_date) FROM silver_job_actuals);

-- Weekly branch scorecard (keeps every dimension the business slices by).
CREATE OR REFRESH MATERIALIZED VIEW gold_branch_weekly
WITH ROW FILTER ${catalog}.governance.region_filter ON (region)
COMMENT 'Weekly branch scorecard: volume, revenue, margin, leakage, survey mix.'
TBLPROPERTIES ('quality' = 'gold')
AS SELECT
  date_trunc('WEEK', completed_date)::DATE AS week_start, region, branch_id, branch_name, customer_segment, move_type, survey_type,
  count(*) AS moves,
  sum(invoice_amount) AS revenue, sum(actual_cost) AS cost_to_serve, sum(gross_margin) AS gross_margin,
  sum(margin_leakage) AS margin_leakage, sum(CASE WHEN is_under_quoted THEN 1 ELSE 0 END) AS under_quoted_moves
FROM gold_move_economics
GROUP BY ALL;
