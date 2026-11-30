# Databricks notebook source
# MAGIC %md
# MAGIC # 05 · Semantic layer: the governed metric view
# MAGIC
# MAGIC Applies `src/semantic/quote_accuracy_metrics.sql`, the single definition of revenue, gross margin %, margin leakage and
# MAGIC under-quote rate used by **both** the Genie Agent and the app's KPIs. It runs in the daily job, so a definition change
# MAGIC ships through code review and redeploys with everything else. (The Genie Agent itself is defined in
# MAGIC `src/semantic/genie_agent.py` and deployed once with `scripts/deploy_semantic_layer.py`.)

# COMMAND ----------

dbutils.widgets.text("catalog", "")
CATALOG = dbutils.widgets.get("catalog")
assert CATALOG
ddl = open("../semantic/quote_accuracy_metrics.sql").read().replace("{{catalog}}", CATALOG)
ddl = "\n".join(l for l in ddl.splitlines() if not l.startswith("--"))
spark.sql(ddl.rstrip().rstrip(";"))
print(f"applied {CATALOG}.intel.quote_accuracy_metrics")

# COMMAND ----------

display(spark.sql(f"""
SELECT `Completed Year`, MEASURE(`Moves`) AS moves, MEASURE(`Revenue`) AS revenue, MEASURE(`Gross Margin Pct`) AS gross_margin_pct,
       MEASURE(`Margin Leakage`) AS margin_leakage, MEASURE(`Under-Quote Rate`) AS under_quote_rate
FROM {CATALOG}.intel.quote_accuracy_metrics GROUP BY ALL ORDER BY 1"""))
