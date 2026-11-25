-- Governed metric definitions for quote accuracy and margin. One definition of "gross margin %" and
-- "margin leakage" shared by Genie, the app and any dashboard. {{catalog}} is substituted at deploy time.
CREATE OR REPLACE VIEW {{catalog}}.intel.quote_accuracy_metrics
WITH METRICS
LANGUAGE YAML
COMMENT 'Quote accuracy and margin metrics for Northstar completed moves (synthetic data).'
AS $$
version: 1.1
source: {{catalog}}.moves.gold_move_economics
comment: "Quote accuracy, cost to serve, gross margin and margin leakage for completed household-goods moves. One row in the source = one completed move."
dimensions:
  - name: Completed Month
    expr: DATE_TRUNC('MONTH', completed_date)
    comment: "Month the move was delivered"
    synonyms: ["month", "delivery month"]
  - name: Completed Quarter
    expr: CONCAT(YEAR(completed_date), '-Q', QUARTER(completed_date))
    comment: "Calendar quarter the move was delivered, e.g. 2026-Q3"
    synonyms: ["quarter"]
  - name: Completed Year
    expr: YEAR(completed_date)
    synonyms: ["year"]
  - name: Region
    expr: region
    synonyms: ["territory", "area"]
  - name: Branch
    expr: branch_name
    synonyms: ["location", "office"]
  - name: Survey Method
    expr: survey_type
    comment: "How the shipment was surveyed: in_home, virtual_video or phone"
    synonyms: ["survey type", "estimate method", "virtual survey", "phone survey"]
  - name: Customer Segment
    expr: customer_segment
    synonyms: ["segment", "customer type"]
  - name: Move Type
    expr: move_type
    comment: "local (<50 miles), intrastate, interstate"
    synonyms: ["long distance", "local move"]
  - name: Service Level
    expr: service_level
    synonyms: ["packing service"]
  - name: Quote Type
    expr: quote_type
    comment: "binding or not_to_exceed"
  - name: Estimator
    expr: estimator_id
    synonyms: ["sales estimator", "estimator id"]
  - name: Home Size
    expr: home_size
  - name: Has Stairs
    expr: stairs_flights > 0
    synonyms: ["stairs", "walk-up"]
  - name: Has Long Carry
    expr: long_carry
measures:
  - name: Moves
    expr: COUNT(1)
    synonyms: ["jobs", "number of moves", "move count"]
  - name: Revenue
    expr: SUM(invoice_amount)
    comment: "Revenue billed (USD)"
    synonyms: ["sales", "billings"]
  - name: Cost to Serve
    expr: SUM(actual_cost)
    comment: "Actual cost of labor, trucks, fuel, materials, accessorials and claims (USD)"
    synonyms: ["actual cost", "cost"]
  - name: Planned Cost
    expr: SUM(estimator_cost_estimate)
    comment: "Cost the estimator planned at quote time (USD)"
  - name: Gross Margin
    expr: SUM(gross_margin)
    comment: "Revenue minus cost to serve (USD)"
  - name: Gross Margin Pct
    expr: SUM(gross_margin) / SUM(invoice_amount)
    comment: "Gross margin as a share of revenue. Company target is 23%."
    synonyms: ["gross margin %", "margin %", "GM%", "margin rate"]
  - name: Margin Leakage
    expr: SUM(margin_leakage)
    comment: "Cost overrun above the estimator's planned cost, floored at zero per move (USD). The KPI pricing owns."
    synonyms: ["leakage", "cost overrun", "overruns", "money lost to under-quoting"]
  - name: Under-Quoted Moves
    expr: COUNT(1) FILTER (WHERE is_under_quoted)
    comment: "Moves whose actual cost exceeded the estimate by more than 10%"
  - name: Under-Quote Rate
    expr: COUNT(1) FILTER (WHERE is_under_quoted) / COUNT(1)
    synonyms: ["under-quoted rate", "share under-quoted", "% under-quoted"]
  - name: Estimate Error MAE
    expr: AVG(ABS(actual_cost - estimator_cost_estimate))
    comment: "Mean absolute error of the estimator's cost estimate (USD)"
    synonyms: ["estimate accuracy", "estimating error"]
  - name: Avg Weight Variance Pct
    expr: AVG(weight_variance_pct)
    comment: "Average of (actual weight - surveyed weight) / surveyed weight"
    synonyms: ["weight variance", "survey weight error"]
$$;
