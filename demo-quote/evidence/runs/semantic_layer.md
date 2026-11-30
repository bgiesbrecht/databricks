# `semantic_layer`: executed notebook with outputs

Job run `917406792566218`, task run `561521535329678`, result **SUCCESS**, duration 40s. 
Source: `src/notebooks/05_semantic_layer`. Exported from the run with `scripts/export_run_evidence.py`; outputs are verbatim apart from marked redactions.

# 05 · Semantic layer: the governed metric view

Applies `src/semantic/quote_accuracy_metrics.sql`, the single definition of revenue, gross margin %, margin leakage and
under-quote rate used by **both** the Genie Agent and the app's KPIs. It runs in the daily job, so a definition change
ships through code review and redeploys with everything else. (The Genie Agent itself is defined in
`src/semantic/genie_agent.py` and deployed once with `scripts/deploy_semantic_layer.py`.)

```python
dbutils.widgets.text("catalog", "")
CATALOG = dbutils.widgets.get("catalog")
assert CATALOG
ddl = open("../semantic/quote_accuracy_metrics.sql").read().replace("{{catalog}}", CATALOG)
ddl = "\n".join(l for l in ddl.splitlines() if not l.startswith("--"))
spark.sql(ddl.rstrip().rstrip(";"))
print(f"applied {CATALOG}.intel.quote_accuracy_metrics")
```

**Output:**

```text
applied relocation_demo.intel.quote_accuracy_metrics
```

```python
display(spark.sql(f"""
SELECT `Completed Year`, MEASURE(`Moves`) AS moves, MEASURE(`Revenue`) AS revenue, MEASURE(`Gross Margin Pct`) AS gross_margin_pct,
       MEASURE(`Margin Leakage`) AS margin_leakage, MEASURE(`Under-Quote Rate`) AS under_quote_rate
FROM {CATALOG}.intel.quote_accuracy_metrics GROUP BY ALL ORDER BY 1"""))
```

**Output:**

| Completed Year | moves | revenue | gross_margin_pct | margin_leakage | under_quote_rate |
|---|---|---|---|---|---|
| 2024 | 25842 | 133484917.35000014 | 0.1560136681614382 | 7424267.749999951 | 0.2282331088925006 |
| 2025 | 28657 | 148910534.71000054 | 0.1531033549399297 | 8773586.88000001 | 0.24911888892766165 |
| 2026 | 27368 | 140262065.14000022 | 0.13692598009896886 | 10057906.479999993 | 0.2906679333528208 |

