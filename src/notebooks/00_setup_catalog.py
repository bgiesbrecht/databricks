# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Unity Catalog setup: schemas, landing volume, governance functions
# MAGIC
# MAGIC Runs once before the pipeline. It creates the governed layout that every later stage writes into:
# MAGIC
# MAGIC | Schema | Holds | Who reads it |
# MAGIC |---|---|---|
# MAGIC | `landing` | Volume `raw`: files as delivered by the source systems | Pipeline only |
# MAGIC | `moves` | Lakeflow pipeline output: bronze → silver → gold | Data engineering; gold is shared with analysts |
# MAGIC | `intel` | Features, model scores, the review queue, metric view | Pricing analysts, the app, Genie |
# MAGIC | `governance` | Masking / row-filter functions and the region access map | Data governance team |
# MAGIC
# MAGIC The PII mask and region row filter are created **before** the pipeline runs, because the pipeline attaches them
# MAGIC directly in its table definitions. That way no ungoverned copy of the data ever exists.

# COMMAND ----------

dbutils.widgets.text("catalog", "")
CATALOG = dbutils.widgets.get("catalog")
assert CATALOG, "catalog parameter is required"
spark.sql(f"USE CATALOG `{CATALOG}`")

# COMMAND ----------

for schema, comment in [
    ("landing", "Raw files exactly as delivered by Northstar source systems (CRM, estimating, dispatch, fuel card)."),
    ("moves", "Lakeflow Declarative Pipeline output: bronze (raw), silver (validated, deduplicated), gold (business-ready)."),
    ("intel", "Quote intelligence: ML features, cost-to-serve predictions, review queue, metric view for Genie."),
    ("governance", "Data-governance objects: PII masks, region row filters, access map."),
]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema} COMMENT '{comment}'")

spark.sql("CREATE VOLUME IF NOT EXISTS landing.raw COMMENT 'Landing zone for source-system extracts (JSON lines and CSV). Ingested by Auto Loader.'")

# COMMAND ----------

# MAGIC %md
# MAGIC ### PII column mask
# MAGIC Customer name, email and phone are visible only to members of `northstar_pii_readers` (customer service).
# MAGIC Everyone else, including pricing analysts, the app and Genie, sees a redacted value.

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE FUNCTION governance.mask_pii(value STRING)
RETURNS STRING
COMMENT 'Column mask: shows customer PII only to members of northstar_pii_readers; everyone else gets a redacted value.'
RETURN CASE
  WHEN is_account_group_member('northstar_pii_readers') THEN value
  WHEN value IS NULL THEN NULL
  ELSE concat('***redacted-', substr(sha2(value, 256), 1, 8))
END
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Region row filter
# MAGIC Branch and regional managers see only their own region's moves. HQ pricing (and the app's service principal) see
# MAGIC every region. The rules live in a table (`governance.region_access`), so access changes without redeploying code.
# MAGIC A `*` region grants all regions.

# COMMAND ----------

spark.sql("""
CREATE TABLE IF NOT EXISTS governance.region_access (
  principal STRING COMMENT 'Account group name or user/service-principal identity',
  region    STRING COMMENT 'Region the principal may see, or * for all regions'
) COMMENT 'Row-level access map used by governance.region_filter.'
""")
spark.sql("""
MERGE INTO governance.region_access t
USING (SELECT * FROM VALUES
  ('northstar_hq_pricing', '*'),
  ('northstar_mgr_northeast', 'Northeast'), ('northstar_mgr_southeast', 'Southeast'),
  ('northstar_mgr_midwest', 'Midwest'),     ('northstar_mgr_south_central', 'South Central'),
  ('northstar_mgr_mountain', 'Mountain'),   ('northstar_mgr_west', 'West')
  AS v(principal, region)) s
ON t.principal = s.principal AND t.region = s.region
WHEN NOT MATCHED THEN INSERT *
""")

spark.sql(f"""
CREATE OR REPLACE FUNCTION governance.region_filter(region STRING)
RETURNS BOOLEAN
COMMENT 'Row filter: workspace admins and principals mapped to * see all regions; regional managers see their own region.'
RETURN is_member('admins') OR EXISTS (
  SELECT 1 FROM `{CATALOG}`.governance.region_access a
  WHERE (a.region = '*' OR a.region = region)
    AND (a.principal = current_user() OR is_account_group_member(a.principal))
)
""")

# COMMAND ----------

display(spark.sql("SHOW FUNCTIONS IN governance").filter("function LIKE '%governance%'"))
display(spark.table("governance.region_access"))
display(spark.sql("SHOW SCHEMAS"))
