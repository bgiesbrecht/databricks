# Databricks notebook source
# MAGIC %md
# MAGIC # 04 Security: labels, the access functions, row filters, grants and an audit
# MAGIC
# MAGIC **Two layers, each doing what only it can do:**
# MAGIC
# MAGIC | Layer | Protects | How |
# MAGIC |---|---|---|
# MAGIC | Volume grants | the **files** | one volume per level; READ VOLUME only for principals cleared for that level. A SQL function cannot give a file to someone without READ VOLUME, and with READ VOLUME they can read any path in it, so this is the only file control |
# MAGIC | Row filters | `doc_files`, `parsed_text`, `chunks`, `doc_fields` | `doc_access(doc_id, level, categories)` = `can_read` (levels, categories, the `clearance` table) **and** `custom_access` (your rules) |
# MAGIC | Search | the same as `chunks` | `SEARCH_BACKEND = "sql"` (default): one SQL statement over `chunks`, so its row filter applies. `"vector_search"`: SELECT on `chunks_<level>_idx` decides which levels can be searched; the indexes hold only ids and vectors, so a hit's text still comes only through `chunks` |
# MAGIC
# MAGIC **Custom rules.** Replace `custom_access` with your own SQL function (same name and arguments, returning
# MAGIC BOOLEAN). It is created only if missing, so a rerun never overwrites yours. Row filter functions run with their
# MAGIC owner's rights, so it may read tables the readers cannot. Tested forms: `EXISTS (SELECT 1 FROM t WHERE t.doc_id =
# MAGIC p_doc_id AND ...)` over one table, and `p_doc_id IN (SELECT ...)`. **Avoid a correlated subquery that joins
# MAGIC tables** (`... JOIN x ON x.col = p_level`): UPDATE and MERGE on the filtered tables then fail with
# MAGIC `INTERNAL_ERROR: Unsupported correlated subquery`, which breaks 05_reclassify.
# MAGIC
# MAGIC **Clearance adds up.** A caller's clearance is the highest level and all the categories of every `clearance` row
# MAGIC for them or their groups.
# MAGIC
# MAGIC **Changing access.** Edit the `clearance` table, or group membership; it applies on the next query.
# MAGIC Changing a document's level or categories is 05_reclassify.

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

# MAGIC %md
# MAGIC ## Label tables

# COMMAND ----------

spark.sql(f"CREATE OR REPLACE TABLE {S}.level_rank (level STRING, rank INT, volume STRING)")
spark.sql(f"INSERT INTO {S}.level_rank VALUES " +
          ", ".join(f"({sql_str(l['level'])}, {l['rank']}, {sql_str(l['volume'])})" for l in LEVELS))

spark.sql(f"""CREATE TABLE IF NOT EXISTS {S}.clearance (principal STRING, max_level STRING, categories ARRAY<STRING>,
  note STRING) COMMENT 'Who may read what: a group or user, the highest level, the categories (* for all)'""")
bad = [f"{p!r}: level {lvl!r}" for p, lvl, _ in CLEARANCE if lvl not in RANK]
bad += [f"{p!r}: categories must be a list, not {cats!r}" for p, _, cats in CLEARANCE if not isinstance(cats, (list, tuple))]
assert not bad, ("CLEARANCE entries are (principal, highest level, [categories]); the level must be one of "
                 f"{list(RANK)}. Fix these in _config:\n  " + "\n  ".join(bad))
stale = spark.sql(f"SELECT principal, max_level FROM {S}.clearance WHERE max_level NOT IN ({', '.join(sql_str(l) for l in RANK)})"
                  ).collect() if spark.catalog.tableExists(f"{S}.clearance") else []
assert not stale, (f"clearance has rows with an unknown level (an earlier run seeded them): {[tuple(r) for r in stale]}. "
                   f"Fix or delete them: DELETE FROM {S}.clearance WHERE max_level NOT IN ({', '.join(sql_str(l) for l in RANK)})")
top = max(LEVELS, key=lambda l: l["rank"])["level"]
# READERS_GROUP may read public documents; the pipeline must see every row to merge and update it.
seed = [(READERS_GROUP, LEVELS[0]["level"], [])] + CLEARANCE + [(ME, top, ["*"])]
spark.createDataFrame([(p, lvl, cats, "runs the pipeline" if p == ME else "public readers" if p == READERS_GROUP
                        else "from _config") for p, lvl, cats in seed],
                      "principal STRING, max_level STRING, categories ARRAY<STRING>, note STRING").createOrReplaceTempView("seed")
spark.sql(f"""MERGE INTO {S}.clearance t USING seed s ON t.principal = s.principal
WHEN NOT MATCHED THEN INSERT *""")   # seeds only: rows already in the table win
display(spark.table(f"{S}.clearance"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## The access functions

# COMMAND ----------

# The caller's clearance is the union of every clearance row that names them or a group they are in: the highest
# level, and all the categories. Written without a correlated subquery joining tables, which UPDATE and MERGE on a
# row-filtered table cannot run (INTERNAL_ERROR "Unsupported correlated subquery"); 05_reclassify needs both.
rank_case = "CASE p_level " + " ".join(f"WHEN '{l['level']}' THEN {l['rank']}" for l in LEVELS) + " END"
mine = f"FROM {S}.clearance c WHERE c.principal = current_user() OR is_account_group_member(c.principal)"
spark.sql(f"""
CREATE OR REPLACE FUNCTION {S}.can_read(p_level STRING, p_categories ARRAY<STRING>) RETURNS BOOLEAN
COMMENT 'True if the caller is cleared (directly or through groups) for the level and every category'
RETURN {rank_case} <= (SELECT coalesce(max(r.rank), -1) FROM {S}.clearance c JOIN {S}.level_rank r ON r.level = c.max_level
                        WHERE c.principal = current_user() OR is_account_group_member(c.principal))
   AND (size(coalesce(p_categories, array())) = 0
        OR array_contains((SELECT flatten(collect_list(c.categories)) {mine}), '*')
        OR size(array_except(p_categories, (SELECT flatten(collect_list(c.categories)) {mine}))) = 0)""")

# Your rules go here: replace this function (same signature). Kept on reruns.
spark.sql(f"""
CREATE FUNCTION IF NOT EXISTS {S}.custom_access(p_doc_id STRING, p_level STRING, p_categories ARRAY<STRING>)
RETURNS BOOLEAN COMMENT 'Custom access rules, applied on top of can_read. Replace with your own.'
RETURN TRUE""")

spark.sql(f"""
CREATE OR REPLACE FUNCTION {S}.doc_access(p_doc_id STRING, p_level STRING, p_categories ARRAY<STRING>) RETURNS BOOLEAN
COMMENT 'The row filter of every document table'
RETURN {S}.can_read(p_level, p_categories) AND {S}.custom_access(p_doc_id, p_level, p_categories)""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Row filters

# COMMAND ----------

for t in doc_tables():
    spark.sql(f"ALTER TABLE {S}.{t} SET ROW FILTER {S}.doc_access ON (doc_id, level, categories)")
    print("row filter on", t)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Grants
# MAGIC
# MAGIC A principal cleared to a level gets READ VOLUME on that level's volume and every lower one, and SELECT on those
# MAGIC levels' indexes. Everyone in `READERS_GROUP` gets the public level. Nobody but the pipeline gets the landing
# MAGIC volume, `chunks_<level>` tables or `clearance`.

# COMMAND ----------

filtered = doc_tables()
grants = []
for p, lvl, _ in [(READERS_GROUP, LEVELS[0]["level"], [])] + CLEARANCE:
    grants += [f"GRANT USE CATALOG ON CATALOG `{CATALOG}` TO `{p}`", f"GRANT USE SCHEMA ON SCHEMA {S} TO `{p}`"]
    grants += [f"GRANT SELECT ON TABLE {S}.{t} TO `{p}`" for t in filtered]
    for l in LEVELS:
        if l["rank"] <= RANK[lvl]:
            grants.append(f"GRANT READ VOLUME ON VOLUME {S}.{l['volume']} TO `{p}`")
            if SEARCH_BACKEND == "vector_search":
                grants.append(f"GRANT SELECT ON TABLE {idx_name(l['level'])} TO `{p}`")
failed = {}
for g in dict.fromkeys(grants):
    if APPLY_GRANTS:
        try:
            spark.sql(g)
            print("ran    " + g)
        except Exception as e:  # most often: the group does not exist yet
            failed[g] = str(e).splitlines()[0][:200]
            print("FAILED " + g + "\n       " + failed[g])
    else:
        print("to run " + g)
print("\nThe principals must exist first (account groups, users or service principals):",
      sorted({READERS_GROUP} | {p for p, _, _ in CLEARANCE}))
print(f"\nAlso, outside SQL: CAN QUERY on the serving endpoint {EMBEDDING_ENDPOINT} for every reader"
      + (f", and CAN USE on the warehouse {SEARCH_WAREHOUSE_ID}" if SEARCH_BACKEND == "sql" and SEARCH_WAREHOUSE_ID else "") + ".")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Audit: what each clearance row may read
# MAGIC
# MAGIC By the level and category rules only (`custom_access` depends on who asks, so it is not in this table).

# COMMAND ----------

audit = spark.sql(f"""
SELECT c.principal, c.max_level, c.categories AS cleared_for, d.level, count(*) AS docs,
       count_if(dl.rank <= cl.rank AND (array_contains(c.categories, '*')
                OR size(array_except(coalesce(d.categories, array()), c.categories)) = 0)) AS readable
FROM {S}.clearance c JOIN {S}.level_rank cl ON cl.level = c.max_level
CROSS JOIN {S}.doc_files d JOIN {S}.level_rank dl ON dl.level = d.level
GROUP BY ALL ORDER BY c.principal, d.level""")
display(audit)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check, as you: the filters, the files and search
# MAGIC
# MAGIC **You see everything here:** the pipeline principal has a clearance row for every level and category (`*`). To
# MAGIC see a denial, run these cells (or `secure_search`) as a user or service principal in one of the reader groups.

# COMMAND ----------

display(spark.sql(f"""SELECT 'doc_files' AS t, level, count(*) AS rows FROM {S}.doc_files GROUP BY ALL
UNION ALL SELECT 'chunks', level, count(*) FROM {S}.chunks GROUP BY ALL ORDER BY t, level"""))

# One file of each level, read through the FILE reference (READ VOLUME on that volume, or NULL).
display(spark.sql(f"""SELECT level, doc_id, f.uri, length(try_cast(f AS BINARY)) AS bytes_read FROM {S}.doc_files
QUALIFY row_number() OVER (PARTITION BY level ORDER BY doc_id) = 1 ORDER BY level"""))

res, note = secure_search("late delivery complaint", k=5)
print("search as", ME, "|", note)
display(res)
assert not failed, f"{len(failed)} grants failed (see above); create the missing principals, then rerun this notebook"
print("Next: 05_reclassify, when labels change")
