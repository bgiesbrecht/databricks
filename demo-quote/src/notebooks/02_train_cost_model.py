# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Train the cost-to-serve model
# MAGIC
# MAGIC **Business question:** when an estimator writes a quote, what will this move *actually* cost to serve?
# MAGIC
# MAGIC Today the estimator's rate-card estimate is the only answer, and on completed moves it misses badly enough
# MAGIC that about a quarter of moves run more than 10% over plan. This notebook trains a model that predicts actual cost
# MAGIC from facts known **at quote time** only (the survey, the move profile, branch labor rate, that week's diesel,
# MAGIC and the estimator's own estimate). It then checks the model against the estimator on moves it has never seen.
# MAGIC
# MAGIC * **Split by time, not at random:** train on moves completed before 2026-06, validate on Jun–Aug 2026, and
# MAGIC   test on Sep 2026 onward. The test window includes the late-2026 diesel spike, so it measures robustness to drift.
# MAGIC * **Baseline = the current process** (`estimator_cost_estimate`). The model is promoted only if it beats it.
# MAGIC * Every run is tracked in MLflow. The winner is registered in Unity Catalog with a `@champion` alias.

# COMMAND ----------

dbutils.widgets.text("catalog", "")
CATALOG = dbutils.widgets.get("catalog")
assert CATALOG
MODEL_NAME = f"{CATALOG}.intel.cost_to_serve_model"
TRAIN_END, VALID_END = "2026-06-01", "2026-09-01"

# COMMAND ----------

import json
import mlflow
import numpy as np
import pandas as pd
from mlflow.models import infer_signature
from sklearn.compose import ColumnTransformer
from sklearn.linear_model import Ridge
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler
from xgboost import XGBRegressor

mlflow.set_registry_uri("databricks-uc")
user = spark.sql("SELECT current_user()").first()[0]
mlflow.set_experiment(f"/Users/{user}/northstar_cost_to_serve")

NUMERIC = ["distance_miles", "est_weight_lbs", "stairs_flights", "storage_days", "branch_labor_rate_hr",
           "diesel_at_quote", "estimator_cost_estimate", "discount_pct", "move_month"]
BOOLEAN = ["long_carry", "elevator", "piano", "safe", "fine_art"]
CATEGORICAL = ["survey_type", "service_level", "move_type", "home_size", "customer_segment", "region", "estimator_id"]
FEATURES = NUMERIC + BOOLEAN + CATEGORICAL
TARGET = "actual_cost"

# COMMAND ----------

df = (spark.table(f"{CATALOG}.moves.gold_move_economics")
        .selectExpr("*", "month(requested_move_date) AS move_month")
        .select("move_id", "completed_date", "margin_leakage", "is_under_quoted", "quoted_price", "invoice_amount", TARGET, *FEATURES)
        .toPandas())
for c in BOOLEAN:
    df[c] = df[c].astype(int)
df["completed_date"] = pd.to_datetime(df["completed_date"])
train = df[df.completed_date < TRAIN_END]
valid = df[(df.completed_date >= TRAIN_END) & (df.completed_date < VALID_END)]
test = df[df.completed_date >= VALID_END]
print(f"train {len(train):,}  valid {len(valid):,}  test {len(test):,}  (completed moves)")
print(f"test window {test.completed_date.min().date()} .. {test.completed_date.max().date()}")

# COMMAND ----------

def metrics(y, pred, frame):
    """Accuracy plus the business view: how well the prediction flags under-quoted moves."""
    err = pred - y
    flag = pred > frame.estimator_cost_estimate * 1.10            # model says: this quote will run >10% over
    actual = frame.is_under_quoted.astype(bool)
    caught = frame.margin_leakage[flag].sum()
    return {
        "mae_usd": float(np.abs(err).mean()),
        "mape": float((np.abs(err) / y).mean()),
        "bias_usd": float(err.mean()),
        "under_quote_precision": float((flag & actual).sum() / max(flag.sum(), 1)),
        "under_quote_recall": float((flag & actual).sum() / max(actual.sum(), 1)),
        "leakage_caught_share": float(caught / frame.margin_leakage.sum()),
        "leakage_caught_usd": float(caught),
    }

baseline = {s: metrics(f[TARGET].values, f.estimator_cost_estimate.values, f) for s, f in [("valid", valid), ("test", test)]}
# The estimator never flags their own quote, so detection metrics are zero by definition.
print("BASELINE (estimator rate card)")
print(pd.DataFrame(baseline).T[["mae_usd", "mape", "bias_usd"]].round(3).to_string())

# COMMAND ----------

pre = ColumnTransformer([
    ("num", "passthrough", NUMERIC + BOOLEAN),
    ("cat", OneHotEncoder(handle_unknown="ignore", min_frequency=20), CATEGORICAL),
])
pre_linear = ColumnTransformer([
    ("num", StandardScaler(), NUMERIC + BOOLEAN),
    ("cat", OneHotEncoder(handle_unknown="ignore", min_frequency=20), CATEGORICAL),
])
candidates = {
    "ridge": Pipeline([("pre", pre_linear), ("model", Ridge(alpha=1.0))]),
    "xgboost": Pipeline([("pre", pre), ("model", XGBRegressor(
        n_estimators=700, learning_rate=0.05, max_depth=7, subsample=0.85, colsample_bytree=0.8,
        min_child_weight=5, reg_lambda=2.0, objective="reg:squarederror", tree_method="hist", random_state=7))]),
}

results, fitted = {}, {}
for name, pipe in candidates.items():
    with mlflow.start_run(run_name=name) as run:
        pipe.fit(train[FEATURES], train[TARGET])
        m_valid = metrics(valid[TARGET].values, pipe.predict(valid[FEATURES]), valid)
        m_test = metrics(test[TARGET].values, pipe.predict(test[FEATURES]), test)
        mlflow.log_params({"algorithm": name, "n_train": len(train), "train_end": TRAIN_END, "valid_end": VALID_END})
        mlflow.log_metrics({f"valid_{k}": v for k, v in m_valid.items()})
        mlflow.log_metrics({f"test_{k}": v for k, v in m_test.items()})
        mlflow.log_metrics({"baseline_test_mae_usd": baseline["test"]["mae_usd"], "baseline_test_mape": baseline["test"]["mape"]})
        mlflow.set_tags({"use_case": "quote_cost_to_serve", "synthetic_data": "true"})
        sig = infer_signature(train[FEATURES].head(50), pipe.predict(train[FEATURES].head(50)))
        info = mlflow.sklearn.log_model(pipe, name="model", signature=sig, input_example=train[FEATURES].head(3))
        results[name] = {"run_id": run.info.run_id, "model_uri": info.model_uri, "valid": m_valid, "test": m_test}
        fitted[name] = pipe

summary = pd.DataFrame({
    "estimator (today)": {**baseline["test"], "under_quote_precision": None, "under_quote_recall": 0.0, "leakage_caught_share": 0.0, "leakage_caught_usd": 0.0},
    **{n: r["test"] for n, r in results.items()},
}).T
print("HOLD-OUT TEST (Sep 2026 onward, includes the diesel spike)")
print(summary.round(3).to_string())

# COMMAND ----------

# MAGIC %md ## Promotion gate
# MAGIC Pick the best model on **validation** MAE (the test set stays untouched until here). Then promote it only if
# MAGIC on the hold-out it (1) cuts the estimator's MAE by at least 25% and (2) catches at least half of margin leakage.

# COMMAND ----------

best = min(results, key=lambda n: results[n]["valid"]["mae_usd"])
bt = results[best]["test"]
gate = {
    "mae_reduction_vs_estimator": 1 - bt["mae_usd"] / baseline["test"]["mae_usd"],
    "leakage_caught_share": bt["leakage_caught_share"],
}
passed = gate["mae_reduction_vs_estimator"] >= 0.25 and gate["leakage_caught_share"] >= 0.5
print(f"best on validation: {best}")
print(json.dumps({k: round(v, 3) for k, v in gate.items()}, indent=2), "->", "PROMOTE" if passed else "HOLD")

mv = mlflow.register_model(results[best]["model_uri"], MODEL_NAME)
client = mlflow.MlflowClient()
client.update_registered_model(MODEL_NAME, description=(
    "Predicts the actual cost to serve a household-goods move at quote time (USD). Trained on completed Northstar "
    "moves (synthetic). Used to flag under-quoted moves for pricing review."))
client.set_model_version_tag(MODEL_NAME, mv.version, "algorithm", best)
client.set_model_version_tag(MODEL_NAME, mv.version, "test_mae_usd", f"{bt['mae_usd']:.0f}")
client.set_model_version_tag(MODEL_NAME, mv.version, "gate", "passed" if passed else "failed")
client.set_registered_model_alias(MODEL_NAME, "challenger", mv.version)
if passed:
    client.set_registered_model_alias(MODEL_NAME, "champion", mv.version)
print(f"registered {MODEL_NAME} v{mv.version}; aliases: {client.get_model_version(MODEL_NAME, mv.version).aliases}")

# COMMAND ----------

# MAGIC %md ## Where does the estimator go wrong, and does the model fix it?
# MAGIC Hold-out error by survey type: the estimator's bias grows with remote surveys, while the model's stays near zero.

# COMMAND ----------

t = test.assign(model_pred=fitted[best].predict(test[FEATURES]))
by_survey = t.groupby("survey_type").apply(lambda g: pd.Series({
    "moves": len(g),
    "estimator_bias_usd": (g.estimator_cost_estimate - g[TARGET]).mean(),
    "model_bias_usd": (g.model_pred - g[TARGET]).mean(),
    "estimator_mae_usd": (g.estimator_cost_estimate - g[TARGET]).abs().mean(),
    "model_mae_usd": (g.model_pred - g[TARGET]).abs().mean(),
}), include_groups=False)
print(by_survey.round(0).to_string())

# Annualize the business case from the hold-out window
days = (test.completed_date.max() - test.completed_date.min()).days + 1
annual_leak = test.margin_leakage.sum() * 365 / days
annual_caught = bt["leakage_caught_usd"] * 365 / days
print(f"\nhold-out window {days} days: leakage ${test.margin_leakage.sum():,.0f}, flagged-move leakage ${bt['leakage_caught_usd']:,.0f}")
print(f"annualized: leakage ${annual_leak:,.0f}/yr, of which on model-flagged quotes ${annual_caught:,.0f}/yr")

# COMMAND ----------

dbutils.notebook.exit(json.dumps({
    "model": MODEL_NAME, "version": int(mv.version), "algorithm": best, "promoted": passed,
    "test_mae_usd": round(bt["mae_usd"], 0), "baseline_test_mae_usd": round(baseline["test"]["mae_usd"], 0),
    "test_mape": round(bt["mape"], 4), "baseline_test_mape": round(baseline["test"]["mape"], 4),
    "under_quote_precision": round(bt["under_quote_precision"], 3), "under_quote_recall": round(bt["under_quote_recall"], 3),
    "leakage_caught_share": round(bt["leakage_caught_share"], 3), "annualized_leakage_on_flagged_usd": round(annual_caught, 0),
}))
