# Databricks notebook source
# MAGIC %md
# MAGIC # 03 Extract fields: `ai_extract` by document type, labelled like the document
# MAGIC
# MAGIC Reads `FIELDS` in `_config` (field names per document type; `"*"` for every other type) and writes one row per
# MAGIC document and field to `doc_fields`, carrying the document's level and categories so 04's row filter applies.
# MAGIC Only documents not yet extracted are sent to the model; `REEXTRACT = True` redoes all of them (for example
# MAGIC after changing `FIELDS`).

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

REEXTRACT = False           # True: extract every document again (after changing FIELDS)
REEXTRACT_TYPES = []        # or just these document types again, for example ["news_item"]

spark.sql(f"""CREATE TABLE IF NOT EXISTS {S}.doc_fields (doc_id STRING, type STRING, field STRING, value STRING,
  level STRING, categories ARRAY<STRING>, extracted_at TIMESTAMP)""")
if REEXTRACT:
    spark.sql(f"DELETE FROM {S}.doc_fields WHERE true")
elif REEXTRACT_TYPES:
    spark.sql(f"DELETE FROM {S}.doc_fields WHERE type IN ({', '.join(sql_str(t) for t in REEXTRACT_TYPES)})")

default = FIELDS.get("*", [])
cases = " ".join(f"WHEN {sql_str(t)} THEN to_json(ai_extract(p.text, {sql_arr(fs)}))"
                 for t, fs in FIELDS.items() if t != "*")
expr = (f"CASE d.type {cases} ELSE " if cases else "") + \
       (f"to_json(ai_extract(p.text, {sql_arr(default)}))" if default else "NULL") + (" END" if cases else "")

import pandas as pd
display(pd.DataFrame([(t, ", ".join(fs)) for t, fs in FIELDS.items()], columns=["type", "fields"]))

spark.sql(f"""
INSERT INTO {S}.doc_fields
WITH x AS (
  SELECT d.doc_id, d.type, d.level, d.categories, {expr} AS j
  FROM {S}.parsed_text p JOIN {S}.doc_files d USING (doc_id)
  WHERE d.doc_id NOT IN (SELECT doc_id FROM {S}.doc_fields) AND length(p.text) > 0)
SELECT doc_id, type, kv.key, kv.value, level, categories, current_timestamp()
FROM x LATERAL VIEW OUTER explode(from_json(j, 'map<string,string>')) kv AS key, value""")
# OUTER: a document with no fields found keeps one row (field NULL), so it is not sent to the model again

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check: fields per type

# COMMAND ----------

by_type = spark.sql(f"""
SELECT d.type, count(DISTINCT d.doc_id) AS docs, count(DISTINCT x.doc_id) AS extracted_docs, count(x.field) AS fields_found,
       count_if(x.value IS NOT NULL AND trim(x.value) <> '') AS with_a_value
FROM {S}.doc_files d LEFT JOIN {S}.doc_fields x USING (doc_id) GROUP BY d.type ORDER BY d.type""").toPandas()
display(by_type)
assert (by_type.extracted_docs == by_type.docs).all(), by_type   # every document went through ai_extract
if (by_type.fields_found == 0).any():
    print("No fields found for these types; check FIELDS in _config:", list(by_type.type[by_type.fields_found == 0]))
display(spark.sql(f"SELECT * FROM {S}.doc_fields WHERE field IS NOT NULL ORDER BY doc_id, field LIMIT 40"))
print("Next, 04_security")
