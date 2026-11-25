# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Governance: classify, then prove the controls work
# MAGIC
# MAGIC The PII mask and region row filter were attached by the pipeline when it created the tables (see `src/pipeline`).
# MAGIC This notebook adds classification tags and then **tests** the controls, printing the results:
# MAGIC
# MAGIC 1. **Classification.** `data_classification` and `pii_type` are governed tags (metastore tag policies with fixed
# MAGIC    allowed values). The `northstar_*` tags are plain tags for discovery.
# MAGIC 2. **Column masks.** Whoever runs this notebook is not in `northstar_pii_readers`, so PII must come back redacted.
# MAGIC 3. **Row filter.** The filter function is evaluated for a regional manager and for HQ, using the access map.
# MAGIC 4. **Least privilege.** Effective grants on the gold and intel layers. The app's service principal reads gold and
# MAGIC    intel only and has no grant on bronze or silver (where the PII lives).
# MAGIC 5. **Lineage.** Unity Catalog lineage from the raw files to the review queue, read from the system tables.

# COMMAND ----------

dbutils.widgets.text("catalog", "")
CATALOG = dbutils.widgets.get("catalog")
assert CATALOG
spark.sql(f"USE CATALOG `{CATALOG}`")

# COMMAND ----------

tags = [
    ("moves.bronze_moves", "TABLE", {"data_classification": "pii", "northstar_domain": "pricing", "northstar_layer": "bronze"}),
    ("moves.silver_moves", "TABLE", {"data_classification": "pii", "northstar_domain": "pricing", "northstar_layer": "silver"}),
    ("moves.gold_move_economics", "TABLE", {"northstar_domain": "pricing", "northstar_layer": "gold", "certified": "true"}),
    ("moves.gold_branch_weekly", "TABLE", {"northstar_domain": "pricing", "northstar_layer": "gold", "certified": "true"}),
    ("moves.gold_open_quotes", "TABLE", {"northstar_domain": "pricing", "northstar_layer": "gold", "certified": "true"}),
    ("intel.quote_risk_scores", "TABLE", {"northstar_domain": "pricing", "northstar_layer": "intel", "ml_generated": "true"}),
    ("intel.quote_review_queue", "TABLE", {"northstar_domain": "pricing", "northstar_layer": "intel", "ml_generated": "true", "genai_generated": "true"}),
]
for name, _, t in tags:
    kv = ", ".join(f"'{k}' = '{v}'" for k, v in t.items())
    spark.sql(f"ALTER TABLE {name} SET TAGS ({kv})")
for col, pii_type in [("customer_name", "name"), ("customer_email", "email"), ("customer_phone", "phone")]:
    spark.sql(f"ALTER TABLE moves.silver_moves ALTER COLUMN {col} SET TAGS ('data_classification' = 'pii', 'pii_type' = '{pii_type}')")

display(spark.sql(f"""
SELECT schema_name, table_name, column_name, tag_name, tag_value FROM (
  SELECT schema_name, table_name, NULL AS column_name, tag_name, tag_value FROM system.information_schema.table_tags WHERE catalog_name = '{CATALOG}'
  UNION ALL
  SELECT schema_name, table_name, column_name, tag_name, tag_value FROM system.information_schema.column_tags WHERE catalog_name = '{CATALOG}'
) ORDER BY schema_name, table_name, column_name NULLS FIRST, tag_name"""))

# COMMAND ----------

# MAGIC %md ### Column mask test: PII is redacted for anyone outside `northstar_pii_readers`

# COMMAND ----------

print("running as:", spark.sql("SELECT current_user()").first()[0])
print("member of northstar_pii_readers:", spark.sql("SELECT is_account_group_member('northstar_pii_readers')").first()[0])
display(spark.sql("SELECT move_id, customer_name, customer_email, customer_phone, customer_segment, origin_branch_id FROM moves.silver_moves ORDER BY move_id LIMIT 5"))
display(spark.sql(f"""
SELECT table_name, column_name, mask_name FROM {CATALOG}.information_schema.column_masks WHERE table_schema = 'moves' ORDER BY 1, 2"""))

# COMMAND ----------

# MAGIC %md ### Row filter: who sees which regions
# MAGIC The access map is data, so a new regional manager is one `INSERT`, with no code change.

# COMMAND ----------

display(spark.table("governance.region_access").orderBy("region", "principal"))
display(spark.sql(f"""
SELECT table_name, filter_name, target_columns FROM {CATALOG}.information_schema.row_filters WHERE table_schema = 'moves' ORDER BY 1"""))
display(spark.sql("""
SELECT a.principal, r.region,
       EXISTS (SELECT 1 FROM governance.region_access x WHERE x.principal = a.principal AND (x.region = '*' OR x.region = r.region)) AS can_see
FROM (SELECT DISTINCT principal FROM governance.region_access WHERE principal IN ('northstar_hq_pricing', 'northstar_mgr_west', 'northstar_mgr_midwest')) a
CROSS JOIN (SELECT DISTINCT region FROM moves.dim_branches) r
ORDER BY a.principal, r.region"""))

# COMMAND ----------

# MAGIC %md ### Least privilege: effective grants

# COMMAND ----------

for securable in ["SCHEMA moves", "SCHEMA intel", "TABLE moves.silver_moves", "TABLE moves.gold_move_economics", "TABLE intel.quote_review_queue"]:
    rows = spark.sql(f"SHOW GRANTS ON {securable}").collect()
    print(f"\n{securable}")
    for r in rows:
        if r.Principal not in ("account users",):
            print(f"  {r.Principal:<40} {r.ActionType:<16} {r.ObjectType} {r.ObjectKey}")

# COMMAND ----------

# MAGIC %md ### Lineage: raw files → review queue (from `system.access.table_lineage`)

# COMMAND ----------

display(spark.sql(f"""
SELECT DISTINCT coalesce(source_table_full_name, source_path) AS source, target_table_full_name AS target, entity_type
FROM system.access.table_lineage
WHERE (target_table_full_name LIKE '{CATALOG}.%' OR source_table_full_name LIKE '{CATALOG}.%')
  AND target_table_full_name IS NOT NULL
  AND event_date >= current_date() - 7
ORDER BY target, source"""))
