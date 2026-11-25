# Databricks App evidence: `northstar-quote-review`

These are live responses from the deployed app's API, called from a signed-in browser session after the incremental run.
The app runs as its own service principal: Lakebase for the queue and decisions, the SQL warehouse for metric-view KPIs, and
the Genie Conversation API. The analyst identity on each decision comes from the signed-in user. E-mails are redacted.

The decision write-backs themselves (`POST /api/quote/{id}/decision`) appear in the decision history below, in
[`lakebase.md`](lakebase.md) (Postgres) and in Unity Catalog via Lakehouse Sync. Decision 4 was entered with a wrong note
and corrected by decision 5. The log is append-only, so corrections are new entries.

## `GET /api/health`

HTTP 200 in 122 ms (browser round trip)

```json
{
  "app": "ok",
  "queue_rows": 557,
  "lakebase_ms": 33.3
}
```

## `GET /api/kpis`: metric view (SQL warehouse) + open pipeline and decisions (Lakebase)

HTTP 200 in 1527 ms (browser round trip)

```json
{
  "quarters": [
    {"quarter": "2026-Q4", "moves": "4342", "revenue": "2.2317179E7", "gross_margin": "2692851.0", "gross_margin_pct": "0.1207", "margin_leakage": "1900535.0", "under_quoted_rate": "0.3422"},
    {"quarter": "2026-Q3", "moves": "11231", "revenue": "5.7382072E7", "gross_margin": "7757016.0", "gross_margin_pct": "0.1352", "margin_leakage": "4190579.0", "under_quoted_rate": "0.2943"},
    {"quarter": "2026-Q2", "moves": "7409", "revenue": "3.7887365E7", "gross_margin": "5359664.0", "gross_margin_pct": "0.1415", "margin_leakage": "2565694.0", "under_quoted_rate": "0.2764"},
    {"quarter": "2026-Q1", "moves": "4386", "revenue": "2.267545E7", "gross_margin": "3395990.0", "gross_margin_pct": "0.1498", "margin_leakage": "1401098.0", "under_quoted_rate": "0.2544"}
  ],
  "by_survey": [
    {"survey_type": "virtual_video", "moves": "15726", "under_quoted_rate": "0.3343", "margin_leakage": "6354637.0"},
    {"survey_type": "phone", "moves": "4784", "under_quoted_rate": "0.4569", "margin_leakage": "2706534.0"},
    {"survey_type": "in_home", "moves": "10895", "under_quoted_rate": "0.1416", "margin_leakage": "2275935.0"}
  ],
  "open_pipeline": [
    {"risk_tier": "medium", "quotes": 325, "quoted_revenue": 1694155, "margin_at_risk": 155519, "uplift": 302931},
    {"risk_tier": "high", "quotes": 232, "quoted_revenue": 1160892, "margin_at_risk": 214270, "uplift": 354941}
  ],
  "decisions": {"quotes_decided": 4, "margin_recovered": 11424}
}
```

## `GET /api/queue?tier=high&status=pending&limit=3`: ranked review queue (Lakebase)

HTTP 200 in 128 ms (browser round trip; `lakebase_ms` is the server-side query time)

```json
{
  "rows": [
    {"quote_id": "Q-0084580", "branch_name": "Northstar Pittsburgh", "region": "Northeast", "move_type": "interstate", "survey_type": "in_home", "requested_move_date": "2026-11-29", "quoted_price": 13317.09, "estimator_cost_estimate": 10783.07, "predicted_cost": 13928.33, "predicted_margin_pct": -0.0459, "recommended_price": 18088.74, "margin_at_risk": 3145.26, "risk_tier": "high", "decision": null},
    {"quote_id": "Q-0083205", "branch_name": "Northstar Miami", "region": "Southeast", "move_type": "interstate", "survey_type": "virtual_video", "requested_move_date": "2026-11-22", "quoted_price": 18179.95, "estimator_cost_estimate": 14720.61, "predicted_cost": 17799.91, "predicted_margin_pct": 0.0209, "recommended_price": 23116.77, "margin_at_risk": 3079.3, "risk_tier": "high", "decision": null},
    {"quote_id": "Q-0083986", "branch_name": "Northstar Los Angeles", "region": "West", "move_type": "interstate", "survey_type": "virtual_video", "requested_move_date": "2026-12-04", "quoted_price": 13136.7, "estimator_cost_estimate": 10983.86, "predicted_cost": 13999.47, "predicted_margin_pct": -0.0657, "recommended_price": 18181.13, "margin_at_risk": 3015.61, "risk_tier": "high", "decision": null}
  ],
  "lakebase_ms": 36.8
}
```

## `GET /api/quote/Q-0084662`: quote detail with SHAP drivers, the AI note, and decision history

HTTP 200 in 132 ms (browser round trip)

```json
{
  "quote": {
    "quote_id": "Q-0084662", "move_id": "MV-0084662", "branch_name": "Northstar Pittsburgh", "region": "Northeast",
    "estimator_id": "EST-PIT-01", "customer_segment": "private_residential", "move_type": "interstate",
    "survey_type": "virtual_video", "service_level": "partial_pack", "home_size": "3br", "distance_miles": 2591,
    "est_weight_lbs": 10430, "stairs_flights": 0, "long_carry": false, "quote_date": "2026-11-19",
    "requested_move_date": "2026-12-02", "quote_type": "not_to_exceed", "discount_pct": 0,
    "estimator_cost_estimate": 19507.26, "quoted_price": 25359.44, "predicted_cost": 24361.08, "predicted_overrun": 4853.82,
    "planned_margin_pct": 0.2308, "predicted_margin_pct": 0.0394, "recommended_price": 31637.77, "margin_at_risk": 4853.82,
    "risk_tier": "high",
    "top_drivers": [{"factor": "distance", "usd": 4041}, {"factor": "surveyed weight", "usd": 927}, {"factor": "branch labor rate", "usd": 429}],
    "model_version": 2, "scored_at": "2026-11-25T23:37:11.079960+00:00",
    "estimator_note": "Your $19,507 estimate is likely to run low, since the model predicts $24,361 and the rate card missed the 2,591-mile distance (+$4,041), the 10,430 lb surveyed weight (+$927), and the branch labor rate (+$429). At the quoted $25,359, the predicted margin is only 3.9%, so I recommend repricing to $31,638 to reach a 23% margin."
  },
  "history": [
    {"decision_id": 5, "action": "escalate", "quoted_price": 25359.44, "final_price": 25359.44, "model_version": 2, "analyst": "<redacted-email>",
     "note": "Correction to previous entry (wrong account noted): private residential, 2,591-mile 3br partial pack. Re-survey in home before confirming; hold price until then.",
     "decided_at": "2026-11-25T23:41:31.115474+00:00"},
    {"decision_id": 4, "action": "keep_price", "quoted_price": 25359.44, "final_price": 25359.44, "model_version": 2, "analyst": "<redacted-email>",
     "note": "Corporate account under a negotiated contract; flagged to account manager for next renewal.",
     "decided_at": "2026-11-25T23:41:02.772658+00:00"}
  ]
}
```

## `POST /api/quote/Q-0084662/decision`: write-back to Lakebase

```json
{"action": "keep_price", "note": "Corporate account under a negotiated contract; flagged to account manager for next renewal."}
```

HTTP 200 in 141 ms. Response: `{"decision_id": 4, "quote_id": "Q-0084662", "action": "keep_price", "final_price": 25359.44, "model_version": 2, "analyst": "<redacted-email>", ...}`
(corrected by decision 5, above).

## `GET /api/queue?status=decided`: the latest decision per quote

HTTP 200 in 126 ms (browser round trip)

| quote_id | branch | survey | quoted | predicted cost | recommended | decision | final price |
|---|---|---|---|---|---|---|---|
| Q-0084662 | Northstar Pittsburgh | virtual_video | 25,359.44 | 24,361.08 | 31,637.77 | escalate | 25,359.44 |
| Q-0084141 | Northstar Phoenix | phone | 11,791.51 | 14,443.52 | 18,757.82 | reprice | 17,500.00 |
| Q-0083529 | Northstar San Francisco Bay | virtual_video | 24,089.52 | 24,686.16 | 32,059.95 | escalate | 24,089.52 |
| Q-0080333 | Northstar Houston | phone | 14,684.70 | 15,708.17 | 20,400.22 | reprice | 20,400.22 |

Repricing added $5,708.49 + $5,715.52 = **$11,424.01**, matching `margin_recovered` in `/api/kpis` and Genie's answer in `genie_transcripts.md`.

## `POST /api/genie`: natural-language question through the app

```json
{"question": "How much margin is at risk in high-risk open quotes for the West region?"}
```

HTTP 200 in 13,495 ms (browser round trip)

```json
{
  "status": "MessageStatus.COMPLETED",
  "text": "High-risk open quotes in the **West** region have **USD 30,450** in margin at risk. Based on the single result shown, the total margin at risk for **West + high-risk** open quotes is **USD 30,450**.",
  "sql": "SELECT SUM(`margin_at_risk`) AS `margin_at_risk`\nFROM `relocation_demo`.`intel`.`quote_risk_scores`\nWHERE `region` = 'West'\n  AND `risk_tier` = 'high'\nGROUP BY ALL",
  "columns": ["margin_at_risk"],
  "rows": [["30449.940000000002"]],
  "description": "You want to see the total margin at risk for open quotes that are classified as high risk in the West region."
}
```
