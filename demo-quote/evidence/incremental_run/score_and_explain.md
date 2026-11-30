# `score_and_explain`: executed notebook with outputs

Job run `1108905972433264`, task run `355491335609137`, result **SUCCESS**, duration 97s. 
Source: `src/notebooks/03_score_and_explain`. Exported from the run with `scripts/export_run_evidence.py`; outputs are verbatim apart from marked redactions.

# 03 · Score open quotes and explain the risky ones

Every quote for a move that hasn't happened yet gets:

1. **Predicted cost to serve**, from the `@champion` model in Unity Catalog.
2. **Margin at risk**: the predicted margin at the quoted price, a risk tier, and a recommended price that
   restores Northstar's 23% target gross margin.
3. **Why**: the top cost drivers, taken from the model's own per-feature contributions (XGBoost SHAP values in
   dollars). We drop the estimator's estimate itself so the drivers show what the rate card *missed*.
4. **A note to the estimator**, written by an LLM with `ai_query`, for every high- or medium-risk quote. The model
   gets only the numbers above, so the note can't invent facts.

Output: `intel.quote_risk_scores` (all open quotes) and `intel.quote_review_queue` (at-risk quotes with notes).
The queue is what syncs to Lakebase for the pricing team's app.

```python
dbutils.widgets.text("catalog", "")
dbutils.widgets.text("llm_endpoint", "databricks-claude-haiku-5-5")
CATALOG = dbutils.widgets.get("catalog")
LLM = dbutils.widgets.get("llm_endpoint")
assert CATALOG
MODEL_NAME = f"{CATALOG}.intel.cost_to_serve_model"
TARGET_MARGIN = 0.23
```

```python
import json
import mlflow
import numpy as np
import pandas as pd
import xgboost as xgb

mlflow.set_registry_uri("databricks-uc")
client = mlflow.MlflowClient()
champ = client.get_model_version_by_alias(MODEL_NAME, "champion")
pipe = mlflow.sklearn.load_model(f"models:/{MODEL_NAME}@champion")
print(f"scoring with {MODEL_NAME} v{champ.version} (@champion), run {champ.run_id}")

NUMERIC = ["distance_miles", "est_weight_lbs", "stairs_flights", "storage_days", "branch_labor_rate_hr",
           "diesel_at_quote", "estimator_cost_estimate", "discount_pct", "move_month"]
BOOLEAN = ["long_carry", "elevator", "piano", "safe", "fine_art"]
CATEGORICAL = ["survey_type", "service_level", "move_type", "home_size", "customer_segment", "region", "estimator_id"]
FEATURES = NUMERIC + BOOLEAN + CATEGORICAL
```

**Output:**

```text
scoring with relocation_demo.intel.cost_to_serve_model v2 (@champion), run 4e994f3ee0ba425caba151e0efbf3aad
```

```python
oq = (spark.table(f"{CATALOG}.moves.gold_open_quotes")
        .selectExpr("*", "month(requested_move_date) AS move_month").toPandas())
for c in BOOLEAN:
    oq[c] = oq[c].astype(int)
print(f"open quotes: {len(oq):,}  move dates {oq.requested_move_date.min()} .. {oq.requested_move_date.max()}")

oq["predicted_cost"] = pipe.predict(oq[FEATURES]).round(2)
oq["predicted_overrun"] = (oq.predicted_cost - oq.estimator_cost_estimate).round(2)
oq["predicted_margin_pct"] = ((oq.quoted_price - oq.predicted_cost) / oq.quoted_price).round(4)
oq["planned_margin_pct"] = ((oq.quoted_price - oq.estimator_cost_estimate) / oq.quoted_price).round(4)
oq["recommended_price"] = np.maximum(oq.quoted_price, oq.predicted_cost / (1 - TARGET_MARGIN)).round(2)
oq["margin_at_risk"] = np.maximum(0, oq.predicted_cost - oq.estimator_cost_estimate).round(2)
oq["risk_tier"] = np.select([oq.predicted_margin_pct < 0.05, oq.predicted_margin_pct < 0.12], ["high", "medium"], "low")
```

**Output:**

```text
{"ts": "2026-11-25 23:36:52.320", "level": "WARNING", "logger": "pyspark.sql.connect.logging", "msg": "Effective usage policy for this session is cct.Cipqb2JzLzYzMDIyNzY0MDI2OTQzMS9ydW5zLzExMDg5MDU5NzI0MzMyNjQQASABMiQwMWEyMTUxMS0zNDJhLTcwMzYtOGRjOC1jYTBkNTFmNjY1OTM6JDBlZDI2YjZmLTNlZDUtMzZkNC1iMjRiLTJmM2U1NDQyY2Y2MUoMCPLhndgGEIDVi9wCUAJYAWABaLHtxbSVxaMNiAEA.", "context": {}}
{"ts": "2026-11-25 23:36:52.320", "level": "WARNING", "logger": "pyspark.sql.connect.logging", "msg": "Effective usage policy for this session is cct.Cipqb2JzLzYzMDIyNzY0MDI2OTQzMS9ydW5zLzExMDg5MDU5NzI0MzMyNjQQASABMiQwMWEyMTUxMS0zNDJhLTcwMzYtOGRjOC1jYTBkNTFmNjY1OTM6JDBlZDI2YjZmLTNlZDUtMzZkNC1iMjRiLTJmM2U1NDQyY2Y2MUoMCPLhndgGEIDVi9wCUAJYAWABaLHtxbSVxaMNiAEA.", "context": {}}
{"ts": "2026-11-25 23:36:52.320", "level": "WARNING", "logger": "pyspark.sql.connect.logging", "msg": "Effective usage policy for this session is cct.Cipqb2JzLzYzMDIyNzY0MDI2OTQzMS9ydW5zLzExMDg5MDU5NzI0MzMyNjQQASABMiQwMWEyMTUxMS0zNDJhLTcwMzYtOGRjOC1jYTBkNTFmNjY1OTM6JDBlZDI2YjZmLTNlZDUtMzZkNC1iMjRiLTJmM2U1NDQyY2Y2MUoMCPLhndgGEIDVi9wCUAJYAWABaLHtxbSVxaMNiAEA.", "context": {}}
```

```text
open quotes: 1,716  move dates 2026-11-22 .. 2027-02-15
```

### Per-quote cost drivers (SHAP contributions in dollars)

```python
pre, booster = pipe.named_steps["pre"], pipe.named_steps["model"].get_booster()
Xt = pre.transform(oq[FEATURES])
contrib = booster.predict(xgb.DMatrix(Xt), pred_contribs=True)[:, :-1]   # last column is the bias term
names = pre.get_feature_names_out()

def original_feature(n):
    n = n.split("__", 1)[1]
    for c in CATEGORICAL:
        if n.startswith(c + "_"):
            return c
    return n

groups = pd.Series([original_feature(n) for n in names])
contrib_df = pd.DataFrame(contrib, columns=names).T.groupby(groups.values).sum().T   # one column per original feature

LABEL = {"survey_type": "survey method", "est_weight_lbs": "surveyed weight", "distance_miles": "distance",
         "stairs_flights": "stairs", "long_carry": "long carry", "diesel_at_quote": "diesel price",
         "service_level": "packing service", "storage_days": "storage", "branch_labor_rate_hr": "branch labor rate",
         "estimator_id": "estimator history", "move_type": "move type", "home_size": "home size", "piano": "piano",
         "safe": "safe", "fine_art": "fine art", "elevator": "elevator", "region": "region",
         "customer_segment": "customer segment", "discount_pct": "discount", "move_month": "season"}

def drivers(i):
    row = contrib_df.iloc[i].drop(labels=["estimator_cost_estimate"], errors="ignore")
    top = row[row > 0].sort_values(ascending=False).head(3)
    return [{"factor": LABEL.get(k, k), "usd": round(float(v), 0)} for k, v in top.items()]

oq["top_drivers"] = [json.dumps(drivers(i)) for i in range(len(oq))]
oq["model_version"] = int(champ.version)
oq["scored_at"] = pd.Timestamp.now(tz="UTC")

print(oq.risk_tier.value_counts().to_string())
cols = ["quote_id", "region", "survey_type", "quoted_price", "estimator_cost_estimate", "predicted_cost", "predicted_margin_pct", "recommended_price", "top_drivers"]
print(oq[oq.risk_tier == "high"].sort_values("margin_at_risk", ascending=False)[cols].head(5).to_string(index=False))
```

**Output:**

```text
risk_tier
low       1159
medium     325
high       232
 quote_id        region   survey_type  quoted_price  estimator_cost_estimate  predicted_cost  predicted_margin_pct  recommended_price                                                                                                                           top_drivers
Q-0084662     Northeast virtual_video      25359.44                 19507.26    24361.080078                0.0394           31637.77   [{"factor": "distance", "usd": 4041.0}, {"factor": "surveyed weight", "usd": 927.0}, {"factor": "branch labor rate", "usd": 429.0}]
Q-0084141      Mountain         phone      11791.51                  9859.12    14443.519531               -0.2249           18757.82            [{"factor": "distance", "usd": 1798.0}, {"factor": "home size", "usd": 1132.0}, {"factor": "survey method", "usd": 997.0}]
Q-0083529          West virtual_video      24089.52                 20141.74    24686.160156               -0.0248           32059.95 [{"factor": "distance", "usd": 4407.0}, {"factor": "branch labor rate", "usd": 730.0}, {"factor": "estimator history", "usd": 436.0}]
Q-0080333 South Central         phone      14684.70                 12278.18    15708.169922               -0.0697           20400.22       [{"factor": "distance", "usd": 1564.0}, {"factor": "surveyed weight", "usd": 927.0}, {"factor": "survey method", "usd": 897.0}]
Q-0084580     Northeast       in_home      13317.09                 10783.07    13928.330078               -0.0459           18088.74  [{"factor": "distance", "usd": 1374.0}, {"factor": "surveyed weight", "usd": 1199.0}, {"factor": "estimator history", "usd": 514.0}]
```

```python
keep = ["quote_id", "move_id", "branch_id", "branch_name", "region", "estimator_id", "customer_segment", "move_type",
        "survey_type", "service_level", "home_size", "distance_miles", "est_weight_lbs", "stairs_flights", "long_carry",
        "piano", "safe", "fine_art", "storage_days", "quote_date", "requested_move_date", "quote_type", "discount_pct",
        "estimator_cost_estimate", "quoted_price", "predicted_cost", "predicted_overrun", "planned_margin_pct",
        "predicted_margin_pct", "recommended_price", "margin_at_risk", "risk_tier", "top_drivers", "model_version", "scored_at"]
scores = spark.createDataFrame(oq[keep].assign(long_carry=oq.long_carry.astype(bool), piano=oq.piano.astype(bool),
                                               safe=oq.safe.astype(bool), fine_art=oq.fine_art.astype(bool)))
scores.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.intel.quote_risk_scores")
spark.sql(f"COMMENT ON TABLE {CATALOG}.intel.quote_risk_scores IS 'Every open quote scored by the cost-to-serve @champion model: predicted cost, margin at risk, risk tier, recommended price, SHAP cost drivers.'")
```

### GenAI: a note to the estimator for every at-risk quote (`ai_query`)
The queue is maintained with `MERGE`, not rebuilt. New at-risk quotes are added with a fresh note, quotes still
at risk keep their note (the LLM is only called for quotes it hasn't explained under this model version), and quotes
no longer at risk are removed. Change Data Feed carries just those changes to Lakebase.

```python
Q = f"{CATALOG}.intel.quote_review_queue"
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {Q} (
  {', '.join(f'{f.name} {f.dataType.simpleString()}' for f in scores.schema.fields)},
  estimator_note STRING COMMENT 'AI-generated note to the estimator (ai_query), grounded only in the model numbers'
)
TBLPROPERTIES (delta.enableChangeDataFeed = true)
COMMENT 'At-risk open quotes (high/medium) with an LLM-written note for the estimator. Synced to Lakebase for the pricing review app.'
""")
spark.sql(f"ALTER TABLE {Q} ALTER COLUMN quote_id SET NOT NULL")
if not spark.sql(f"SELECT 1 FROM {CATALOG}.information_schema.table_constraints WHERE table_schema = 'intel' AND table_name = 'quote_review_queue' AND constraint_type = 'PRIMARY KEY'").count():
    spark.sql(f"ALTER TABLE {Q} ADD CONSTRAINT quote_review_queue_pk PRIMARY KEY (quote_id)")

spark.sql(f"CREATE OR REPLACE TEMP VIEW at_risk AS SELECT * FROM {CATALOG}.intel.quote_risk_scores WHERE risk_tier IN ('high', 'medium')")
spark.sql(f"""
CREATE OR REPLACE TABLE {CATALOG}.intel._note_staging AS
SELECT quote_id,
  ai_query(
    '{LLM}',
    concat(
      'You are a pricing analyst at a household-goods moving company. Write a note of at most 3 sentences to the estimator ',
      'who wrote this quote. Say plainly why the move is likely to cost more than planned, name the top drivers with their ',
      'dollar impact, and recommend the price. Use only the facts given. No greeting, no sign-off.\\n',
      'Quote ', quote_id, ' | ', move_type, ' move, ', cast(distance_miles AS INT), ' miles, ', home_size, ', ', service_level,
      ', surveyed by ', survey_type, ' at ', cast(est_weight_lbs AS INT), ' lb, stairs: ', stairs_flights,
      ', long carry: ', long_carry, '\\n',
      'Estimator cost estimate: $', format_number(estimator_cost_estimate, 0),
      ' | Model predicted cost: $', format_number(predicted_cost, 0),
      ' | Quoted price: $', format_number(quoted_price, 0),
      ' | Predicted margin at this price: ', format_number(predicted_margin_pct * 100, 1), '%',
      ' | Recommended price for 23% margin: $', format_number(recommended_price, 0), '\\n',
      'Top cost drivers the rate card missed (JSON): ', top_drivers
    ),
    modelParameters => named_struct('max_tokens', 1000)
  ) AS estimator_note
FROM at_risk a
WHERE NOT EXISTS (SELECT 1 FROM {Q} q WHERE q.quote_id = a.quote_id AND q.model_version = a.model_version AND length(q.estimator_note) > 50)
""")
n_new = spark.table(f"{CATALOG}.intel._note_staging").count()

cols = [f.name for f in scores.schema.fields]
merge = spark.sql(f"""
MERGE INTO {Q} t
USING (SELECT a.*, n.estimator_note AS new_note FROM at_risk a LEFT JOIN {CATALOG}.intel._note_staging n USING (quote_id)) s
ON t.quote_id = s.quote_id
WHEN MATCHED THEN UPDATE SET {', '.join(f't.{c} = s.{c}' for c in cols)}, t.estimator_note = coalesce(s.new_note, t.estimator_note)
WHEN NOT MATCHED THEN INSERT ({', '.join(cols)}, estimator_note) VALUES ({', '.join(f's.{c}' for c in cols)}, s.new_note)
WHEN NOT MATCHED BY SOURCE THEN DELETE
""").first()
spark.sql(f"DROP TABLE {CATALOG}.intel._note_staging")
print(f"LLM notes generated this run: {n_new}; merge: {merge.asDict()}")
```

**Output:**

```text
LLM notes generated this run: 9; merge: {'num_affected_rows': 580, 'num_updated_rows': 548, 'num_deleted_rows': 23, 'num_inserted_rows': 9}
```

### Push the changes to Lakebase (triggered synced table refresh)

```python
from databricks.sdk import WorkspaceClient
w = WorkspaceClient()
try:
    st = w.postgres.get_synced_table(name=f"synced_tables/{CATALOG}.intel_serving.quote_review_queue")
    upd = w.pipelines.start_update(st.status.pipeline_id)
    print(f"Lakebase sync triggered: pipeline {st.status.pipeline_id} update {upd.update_id}")
except Exception as e:
    print(f"Lakebase synced table not set up yet (scripts/setup_serving.sh creates it): {str(e)[:200]}")
```

**Output:**

```text
Lakebase sync triggered: pipeline dd1c2ae8-2d50-4644-bc30-69f8331560de update 01617317-b4a9-444e-aed8-515ca8cfcd55
```

```python
q = spark.table(f"{CATALOG}.intel.quote_review_queue")
print(f"review queue: {q.count():,} quotes, ${q.agg({'margin_at_risk': 'sum'}).first()[0]:,.0f} margin at risk")
for r in q.orderBy("margin_at_risk", ascending=False).limit(3).collect():
    print(f"\n{r.quote_id} [{r.risk_tier}] quoted ${r.quoted_price:,.0f} -> predicted cost ${r.predicted_cost:,.0f}, recommend ${r.recommended_price:,.0f}")
    print(f"drivers: {r.top_drivers}")
    print(f"note: {r.estimator_note}")

summary = spark.sql(f"""
SELECT risk_tier, count(*) AS quotes, round(sum(quoted_price)) AS quoted_revenue,
       round(sum(margin_at_risk)) AS margin_at_risk, round(sum(recommended_price - quoted_price)) AS repricing_uplift,
       round(avg(predicted_margin_pct), 3) AS avg_predicted_margin
FROM {CATALOG}.intel.quote_risk_scores GROUP BY risk_tier ORDER BY risk_tier
""").toPandas()
print("\n" + summary.to_string(index=False))
```

**Output:**

```text
review queue: 557 quotes, $369,789 margin at risk

Q-0084662 [high] quoted $25,359 -> predicted cost $24,361, recommend $31,638
drivers: [{"factor": "distance", "usd": 4041.0}, {"factor": "surveyed weight", "usd": 927.0}, {"factor": "branch labor rate", "usd": 429.0}]
note: Your $19,507 estimate is likely to run low, since the model predicts $24,361 and the rate card missed the 2,591-mile distance (+$4,041), the 10,430 lb surveyed weight (+$927), and the branch labor rate (+$429). At the quoted $25,359, the predicted margin is only 3.9%, so I recommend repricing to $31,638 to reach a 23% margin.

Q-0084141 [high] quoted $11,792 -> predicted cost $14,444, recommend $18,758
drivers: [{"factor": "distance", "usd": 1798.0}, {"factor": "home size", "usd": 1132.0}, {"factor": "survey method", "usd": 997.0}]
note: The move will likely cost more than planned: the model predicts $14,444 against your $9,859 estimate, so the $11,792 quote runs at a -22.5% predicted margin. The biggest drivers the rate card missed are distance (+$1,798), home size (+$1,132), and survey method (+$997), reflecting the 1,861-mile interstate move, the 4br_plus home, and the phone survey at 7,070 lb. I recommend pricing the move at $18,758 to reach a 23% margin.

Q-0083529 [high] quoted $24,090 -> predicted cost $24,686, recommend $32,060
drivers: [{"factor": "distance", "usd": 4407.0}, {"factor": "branch labor rate", "usd": 730.0}, {"factor": "estimator history", "usd": 436.0}]
note: The estimator's $20,142 figure sits well below the model's predicted $24,686, which leaves the $24,090 quote at a -2.5% predicted margin. The top drivers the rate card missed are distance ($4,407), branch labor rate ($730), and estimator history ($436). I recommend repricing to $32,060 to reach a 23% margin.

risk_tier  quotes  quoted_revenue  margin_at_risk  repricing_uplift  avg_predicted_margin
     high     232       1160892.0        214270.0          354941.0                -0.007
      low    1159       5868816.0        144011.0          367928.0                 0.197
   medium     325       1694155.0        155519.0          302931.0                 0.091
```

```python
dbutils.notebook.exit(json.dumps({"open_quotes": int(len(oq)), "queue": int(q.count()), "model_version": int(champ.version),
                                  "by_tier": summary.set_index("risk_tier").quotes.astype(int).to_dict()}))
```

**Notebook exit value:**

```json
{"open_quotes": 1716, "queue": 557, "model_version": 2, "by_tier": {"high": 232, "low": 1159, "medium": 325}}
```
