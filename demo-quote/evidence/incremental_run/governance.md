# `governance`: executed notebook with outputs

Job run `1108905972433264`, task run `911916345331356`, result **SUCCESS**, duration 51s. 
Source: `src/notebooks/04_governance`. Exported from the run with `scripts/export_run_evidence.py`; outputs are verbatim apart from marked redactions.

# 04 · Governance: classify, then prove the controls work

The PII mask and region row filter were attached by the pipeline when it created the tables (see `src/pipeline`).
This notebook adds classification tags and then **tests** the controls, printing the results:

1. **Classification.** `data_classification` and `pii_type` are governed tags (metastore tag policies with fixed
   allowed values). The `northstar_*` tags are plain tags for discovery.
2. **Column masks.** Whoever runs this notebook is not in `northstar_pii_readers`, so PII must come back redacted.
3. **Row filter.** The filter function is evaluated for a regional manager and for HQ, using the access map.
4. **Least privilege.** Effective grants on the gold and intel layers. The app's service principal reads gold and
   intel only and has no grant on bronze or silver (where the PII lives).
5. **Lineage.** Unity Catalog lineage from the raw files to the review queue, read from the system tables.

```python
dbutils.widgets.text("catalog", "")
CATALOG = dbutils.widgets.get("catalog")
assert CATALOG
spark.sql(f"USE CATALOG `{CATALOG}`")
```

```python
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
```

**Output:**

| schema_name | table_name | column_name | tag_name | tag_value |
|---|---|---|---|---|
| intel | quote_review_queue |  | genai_generated | true |
| intel | quote_review_queue |  | ml_generated | true |
| intel | quote_review_queue |  | northstar_domain | pricing |
| intel | quote_review_queue |  | northstar_layer | intel |
| intel | quote_risk_scores |  | ml_generated | true |
| intel | quote_risk_scores |  | northstar_domain | pricing |
| intel | quote_risk_scores |  | northstar_layer | intel |
| moves | bronze_moves |  | data_classification | pii |
| moves | bronze_moves |  | northstar_domain | pricing |
| moves | bronze_moves |  | northstar_layer | bronze |
| moves | gold_branch_weekly |  | certified | true |
| moves | gold_branch_weekly |  | northstar_domain | pricing |
| moves | gold_branch_weekly |  | northstar_layer | gold |
| moves | gold_move_economics |  | certified | true |
| moves | gold_move_economics |  | northstar_domain | pricing |
| moves | gold_move_economics |  | northstar_layer | gold |
| moves | gold_open_quotes |  | certified | true |
| moves | gold_open_quotes |  | northstar_domain | pricing |
| moves | gold_open_quotes |  | northstar_layer | gold |
| moves | silver_moves |  | data_classification | pii |
| moves | silver_moves |  | northstar_domain | pricing |
| moves | silver_moves |  | northstar_layer | silver |
| moves | silver_moves | customer_email | data_classification | pii |
| moves | silver_moves | customer_email | pii_type | email |
| moves | silver_moves | customer_name | data_classification | pii |

_(3 more rows not shown)_

### Column mask test: PII is redacted for anyone outside `northstar_pii_readers`

```python
print("running as:", spark.sql("SELECT current_user()").first()[0])
print("member of northstar_pii_readers:", spark.sql("SELECT is_account_group_member('northstar_pii_readers')").first()[0])
display(spark.sql("SELECT move_id, customer_name, customer_email, customer_phone, customer_segment, origin_branch_id FROM moves.silver_moves ORDER BY move_id LIMIT 5"))
display(spark.sql(f"""
SELECT table_name, column_name, mask_name FROM {CATALOG}.information_schema.column_masks WHERE table_schema = 'moves' ORDER BY 1, 2"""))
```

**Output:**

```text
running as: <user>
member of northstar_pii_readers: False
```

| move_id | customer_name | customer_email | customer_phone | customer_segment | origin_branch_id |
|---|---|---|---|---|---|
| MV-0000001 | ***redacted-2b1e23e8 | ***redacted-8688bfeb | ***redacted-41152eb6 | private_residential | BR-HOU |
| MV-0000002 | ***redacted-aca8f0f4 | ***redacted-8a23ea0f | ***redacted-941a78ae | corporate_relocation | BR-ATL |
| MV-0000003 | ***redacted-c90c4793 | ***redacted-9236d418 | ***redacted-4b2be2be | corporate_relocation | BR-HOU |
| MV-0000004 | ***redacted-8ef6d3b3 | ***redacted-3f0c7bc8 | ***redacted-409eb25e | corporate_relocation | BR-LAX |
| MV-0000005 | ***redacted-2b5a1a88 | ***redacted-c7187257 | ***redacted-da1edb97 | private_residential | BR-AUS |

| table_name | column_name | mask_name |
|---|---|---|
| silver_moves | customer_email | relocation_demo.governance.mask_pii |
| silver_moves | customer_name | relocation_demo.governance.mask_pii |
| silver_moves | customer_phone | relocation_demo.governance.mask_pii |

### Row filter: who sees which regions
The access map is data, so a new regional manager is one `INSERT`, with no code change.

```python
display(spark.table("governance.region_access").orderBy("region", "principal"))
display(spark.sql(f"""
SELECT table_name, filter_name, target_columns FROM {CATALOG}.information_schema.row_filters WHERE table_schema = 'moves' ORDER BY 1"""))
display(spark.sql("""
SELECT a.principal, r.region,
       EXISTS (SELECT 1 FROM governance.region_access x WHERE x.principal = a.principal AND (x.region = '*' OR x.region = r.region)) AS can_see
FROM (SELECT DISTINCT principal FROM governance.region_access WHERE principal IN ('northstar_hq_pricing', 'northstar_mgr_west', 'northstar_mgr_midwest')) a
CROSS JOIN (SELECT DISTINCT region FROM moves.dim_branches) r
ORDER BY a.principal, r.region"""))
```

**Output:**

| principal | region |
|---|---|
| 0b936fdf-378f-40eb-859d-94315164abc6 | * |
| northstar_hq_pricing | * |
| northstar_mgr_midwest | Midwest |
| northstar_mgr_mountain | Mountain |
| northstar_mgr_northeast | Northeast |
| northstar_mgr_south_central | South Central |
| northstar_mgr_southeast | Southeast |
| northstar_mgr_west | West |

| table_name | filter_name | target_columns |
|---|---|---|
| gold_branch_weekly | relocation_demo.governance.region_filter | region |
| gold_move_economics | relocation_demo.governance.region_filter | region |
| gold_open_quotes | relocation_demo.governance.region_filter | region |

| principal | region | can_see |
|---|---|---|
| northstar_hq_pricing | Midwest | True |
| northstar_hq_pricing | Mountain | True |
| northstar_hq_pricing | Northeast | True |
| northstar_hq_pricing | South Central | True |
| northstar_hq_pricing | Southeast | True |
| northstar_hq_pricing | West | True |
| northstar_mgr_midwest | Midwest | True |
| northstar_mgr_midwest | Mountain | False |
| northstar_mgr_midwest | Northeast | False |
| northstar_mgr_midwest | South Central | False |
| northstar_mgr_midwest | Southeast | False |
| northstar_mgr_midwest | West | False |
| northstar_mgr_west | Midwest | False |
| northstar_mgr_west | Mountain | False |
| northstar_mgr_west | Northeast | False |
| northstar_mgr_west | South Central | False |
| northstar_mgr_west | Southeast | False |
| northstar_mgr_west | West | True |

### Least privilege: effective grants

```python
for securable in ["SCHEMA moves", "SCHEMA intel", "TABLE moves.silver_moves", "TABLE moves.gold_move_economics", "TABLE intel.quote_review_queue"]:
    rows = spark.sql(f"SHOW GRANTS ON {securable}").collect()
    print(f"\n{securable}")
    for r in rows:
        if r.Principal not in ("account users",):
            print(f"  {r.Principal:<40} {r.ActionType:<16} {r.ObjectType} {r.ObjectKey}")
```

**Output:**

```text
SCHEMA moves
  0b936fdf-378f-40eb-859d-94315164abc6     USE SCHEMA       SCHEMA relocation_demo.moves
  fbbab7a9-8f64-47fc-82c7-1eb2c5802929     READ METADATA    METASTORE metastore_aws_us_east_2
  <user>          ALL PRIVILEGES   CATALOG relocation_demo
  <user>          MANAGE           CATALOG relocation_demo
  aec5be3d-de3c-404c-8e60-feed0f265fd3     ALL PRIVILEGES   CATALOG relocation_demo
  aec5be3d-de3c-404c-8e60-feed0f265fd3     MANAGE           CATALOG relocation_demo

SCHEMA intel
  0b936fdf-378f-40eb-859d-94315164abc6     SELECT           SCHEMA relocation_demo.intel
  0b936fdf-378f-40eb-859d-94315164abc6     USE SCHEMA       SCHEMA relocation_demo.intel
  fbbab7a9-8f64-47fc-82c7-1eb2c5802929     READ METADATA    METASTORE metastore_aws_us_east_2
  <user>          ALL PRIVILEGES   CATALOG relocation_demo
  <user>          MANAGE           CATALOG relocation_demo
  aec5be3d-de3c-404c-8e60-feed0f265fd3     ALL PRIVILEGES   CATALOG relocation_demo
  aec5be3d-de3c-404c-8e60-feed0f265fd3     MANAGE           CATALOG relocation_demo

TABLE moves.silver_moves
  fbbab7a9-8f64-47fc-82c7-1eb2c5802929     READ METADATA    METASTORE metastore_aws_us_east_2
  <user>          ALL PRIVILEGES   CATALOG relocation_demo
  <user>          MANAGE           CATALOG relocation_demo
  aec5be3d-de3c-404c-8e60-feed0f265fd3     ALL PRIVILEGES   CATALOG relocation_demo
  aec5be3d-de3c-404c-8e60-feed0f265fd3     MANAGE           CATALOG relocation_demo

TABLE moves.gold_move_economics
  0b936fdf-378f-40eb-859d-94315164abc6     SELECT           TABLE relocation_demo.moves.gold_move_economics
  fbbab7a9-8f64-47fc-82c7-1eb2c5802929     READ METADATA    METASTORE metastore_aws_us_east_2
  <user>          ALL PRIVILEGES   CATALOG relocation_demo
  <user>          MANAGE           CATALOG relocation_demo
  aec5be3d-de3c-404c-8e60-feed0f265fd3     ALL PRIVILEGES   CATALOG relocation_demo
  aec5be3d-de3c-404c-8e60-feed0f265fd3     MANAGE           CATALOG relocation_demo

TABLE intel.quote_review_queue
  0b936fdf-378f-40eb-859d-94315164abc6     SELECT           SCHEMA relocation_demo.intel
  fbbab7a9-8f64-47fc-82c7-1eb2c5802929     READ METADATA    METASTORE metastore_aws_us_east_2
  <user>          ALL PRIVILEGES   CATALOG relocation_demo
  <user>          MANAGE           CATALOG relocation_demo
  aec5be3d-de3c-404c-8e60-feed0f265fd3     ALL PRIVILEGES   CATALOG relocation_demo
  aec5be3d-de3c-404c-8e60-feed0f265fd3     MANAGE           CATALOG relocation_demo
```

### Lineage: raw files → review queue (from `system.access.table_lineage`)

```python
display(spark.sql(f"""
SELECT DISTINCT coalesce(source_table_full_name, source_path) AS source, target_table_full_name AS target, entity_type
FROM system.access.table_lineage
WHERE (target_table_full_name LIKE '{CATALOG}.%' OR source_table_full_name LIKE '{CATALOG}.%')
  AND target_table_full_name IS NOT NULL
  AND event_date >= current_date() - 7
ORDER BY target, source"""))
```

**Output:**

| source | target | entity_type |
|---|---|---|
|  | relocation_demo.governance.region_access | JOB |
|  | relocation_demo.governance.region_access |  |
| relocation_demo.intel.quote_risk_scores | relocation_demo.intel._note_staging | JOB |
| relocation_demo.moves.gold_move_economics | relocation_demo.intel.quote_accuracy_metrics |  |
|  | relocation_demo.intel.quote_review_queue | JOB |
| relocation_demo.intel._note_staging | relocation_demo.intel.quote_review_queue | JOB |
| relocation_demo.intel.quote_risk_scores | relocation_demo.intel.quote_review_queue | JOB |
|  | relocation_demo.intel.quote_risk_scores | JOB |
|  | relocation_demo.intel_serving.event_log_84ea9175_5ea9_4378_8403_7f1a4033da09 | PIPELINE |
|  | relocation_demo.intel_serving.event_log_dd1c2ae8_2d50_4644_bc30_69f8331560de | PIPELINE |
| relocation_demo.intel.quote_review_queue | relocation_demo.intel_serving.quote_review_queue | PIPELINE |
|  | relocation_demo.moves.bronze_fuel_index | PIPELINE |
|  | relocation_demo.moves.bronze_job_actuals | PIPELINE |
|  | relocation_demo.moves.bronze_moves | PIPELINE |
|  | relocation_demo.moves.bronze_quotes | PIPELINE |
| /Volumes/relocation_demo/landing/raw/branches/ | relocation_demo.moves.dim_branches | PIPELINE |
| /Volumes/relocation_demo/landing/raw/estimators/ | relocation_demo.moves.dim_estimators | PIPELINE |
|  | relocation_demo.moves.event_log_c0ea2d2b_52d2_42df_81b0_7610f7117a8a | PIPELINE |
| relocation_demo.moves.gold_move_economics | relocation_demo.moves.gold_branch_weekly | PIPELINE |
| relocation_demo.moves.dim_branches | relocation_demo.moves.gold_move_economics | PIPELINE |
| relocation_demo.moves.silver_fuel_index | relocation_demo.moves.gold_move_economics | PIPELINE |
| relocation_demo.moves.silver_job_actuals | relocation_demo.moves.gold_move_economics | PIPELINE |
| relocation_demo.moves.silver_moves | relocation_demo.moves.gold_move_economics | PIPELINE |
| relocation_demo.moves.silver_quotes | relocation_demo.moves.gold_move_economics | PIPELINE |
| relocation_demo.moves.dim_branches | relocation_demo.moves.gold_open_quotes | PIPELINE |

_(9 more rows not shown)_

