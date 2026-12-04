# Databricks notebook source
# MAGIC %md
# MAGIC # 02 Parse: each document's text
# MAGIC
# MAGIC **What it does.** Reads every document's text. PDFs (the scans included) and Word files go through
# MAGIC `ai_parse_document`; e-mails, web pages and EDI files are text already (a web page's tags are dropped).
# MAGIC
# MAGIC **Reads.** The files notebook 01 put in `/Volumes/<catalog>/<schema>/<volume>/docs/`, and the `documents` table.
# MAGIC
# MAGIC **Writes.** `parsed` (each PDF and Word file's parsed form) and `parsed_text` (one row per document: its text, and
# MAGIC how it was read).
# MAGIC
# MAGIC **The `mode` and `sample` widgets.**
# MAGIC - `mode = run` calls `ai_parse_document` on the files. `mode = load` makes no model call: it loads the text the kit
# MAGIC   measured, from `data/parsed_text.parquet` and `data/parsed.parquet`.
# MAGIC - `sample = all` takes every document; `sample = N` takes the first N of each type (by document id), plus the two
# MAGIC   Hamburg strike articles (news_item-001 and news_item-010), for a cheap trial run. The later notebooks follow
# MAGIC   whatever `parsed_text` holds.
# MAGIC
# MAGIC **Costs.** `mode = run`: `ai_parse_document` on each PDF and Word file, 2,635 for all documents; `sample = 10`
# MAGIC (253 files) took under 3 minutes on serverless. `mode = load`: no model calls, under a minute.

# COMMAND ----------

dbutils.widgets.text("catalog", "main", "catalog")
dbutils.widgets.text("schema", "prograph_search", "schema")
dbutils.widgets.text("volume", "kit", "volume")
dbutils.widgets.text("tpch", "samples.tpch_sf100", "TPC-H SF100 schema")
dbutils.widgets.text("warehouse_id", "", "serverless SQL warehouse id")
dbutils.widgets.dropdown("mode", "load", ["load", "run"], "mode: load (no model calls) or run")
dbutils.widgets.text("sample", "all", "sample: all, or N documents per type")

CATALOG, SCHEMA, VOLUME = (dbutils.widgets.get(w) for w in ("catalog", "schema", "volume"))
MODE, SAMPLE = dbutils.widgets.get("mode"), dbutils.widgets.get("sample").strip().lower()
assert MODE in ("load", "run"), f"mode is load or run, not {MODE!r}"
assert SAMPLE == "all" or (SAMPLE.isdigit() and int(SAMPLE) > 0), f"sample is all or a positive number, not {SAMPLE!r}"
A = {"catalog": CATALOG, "schema": SCHEMA, "sample": SAMPLE, "docs": f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/docs/"}
print("mode", MODE, "| sample", SAMPLE)

# COMMAND ----------

# The documents this run reads: every one, or the first N of each type and the Hamburg strike articles.
spark.sql("""
CREATE OR REPLACE TEMPORARY VIEW selected AS
SELECT doc_id, type FROM IDENTIFIER(:catalog || '.' || :schema || '.documents')
QUALIFY :sample = 'all' OR row_number() OVER (PARTITION BY type ORDER BY doc_id) <= TRY_CAST(:sample AS INT)
     OR doc_id IN ('news_item-001', 'news_item-010')""", args=A)
print(spark.table("selected").count(), "documents selected")

# COMMAND ----------

# MAGIC %md
# MAGIC ## mode = run: `ai_parse_document` on the files

# COMMAND ----------

if MODE == "run":
    spark.sql(r"""
    CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :schema || '.parsed') AS
    SELECT regexp_extract(path, '([^/]+)\\.(pdf|docx)$', 1) AS doc_id, path, ai_parse_document(content) AS parsed
    FROM read_files(:docs, format => 'binaryFile', recursiveFileLookup => true)
    WHERE path RLIKE '\\.(pdf|docx)$' AND regexp_extract(path, '([^/]+)\\.(pdf|docx)$', 1) IN (SELECT doc_id FROM selected)""",
              args=A)
    # The parsed form's elements, joined in reading order. to_json and from_json read the output whether the runtime
    # returns a VARIANT or a STRUCT.
    spark.sql(r"""
    CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :schema || '.parsed_text') AS
    SELECT doc_id, array_join(transform(from_json(to_json(parsed),
                                                  'struct<document:struct<elements:array<struct<content:string>>>>').document.elements,
                                        e -> e.content), '\n\n') AS text, 'ai_parse_document' AS via
    FROM IDENTIFIER(:catalog || '.' || :schema || '.parsed')
    UNION ALL
    SELECT regexp_extract(_metadata.file_path, '([^/]+)\\.(eml|html|x12)$', 1) AS doc_id,
           CASE WHEN _metadata.file_path LIKE '%.html' THEN regexp_replace(value, '<[^>]+>', ' ') ELSE value END AS text,
           'text file' AS via
    FROM read_files(:docs, format => 'text', wholeText => true, recursiveFileLookup => true)
    WHERE _metadata.file_path RLIKE '\\.(eml|html|x12)$'
      AND regexp_extract(_metadata.file_path, '([^/]+)\\.(eml|html|x12)$', 1) IN (SELECT doc_id FROM selected)""", args=A)

# COMMAND ----------

# MAGIC %md
# MAGIC ## mode = load: the measured text, no model calls

# COMMAND ----------

import os, shutil

if MODE == "load":
    DATA, STAGE = os.path.abspath("../data"), f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/data"
    os.makedirs(STAGE, exist_ok=True)
    for name in ("parsed", "parsed_text"):
        if os.path.exists(f"{DATA}/{name}.parquet"):
            shutil.copy(f"{DATA}/{name}.parquet", f"{STAGE}/{name}.parquet")
        (spark.read.parquet(f"{STAGE}/{name}.parquet").join(spark.table("selected").select("doc_id"), "doc_id", "left_semi")
         .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.{SCHEMA}.{name}"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check: every selected document has text

# COMMAND ----------

by_type = spark.sql("""
SELECT s.type, count(*) AS selected, count(p.doc_id) AS parsed, count_if(length(p.text) < 50) AS nearly_empty,
       count_if(p.via = 'ai_parse_document') AS by_ai_parse_document
FROM selected s LEFT JOIN IDENTIFIER(:catalog || '.' || :schema || '.parsed_text') p USING (doc_id)
GROUP BY s.type ORDER BY s.type""", args=A).toPandas()
display(by_type)
n_text = spark.sql("SELECT count(*) AS n FROM IDENTIFIER(:catalog || '.' || :schema || '.parsed_text')", args=A).first()["n"]
assert (by_type.parsed == by_type.selected).all() and by_type.nearly_empty.sum() == 0, by_type
assert n_text == by_type.selected.sum(), (n_text, by_type.selected.sum())

# COMMAND ----------

# The Hamburg strike, as read: news_item-010
print(spark.sql("SELECT via, text FROM IDENTIFIER(:catalog || '.' || :schema || '.parsed_text') WHERE doc_id = 'news_item-010'",
                args=A).first().asDict()["text"][:1500])

# COMMAND ----------

# A parsed PDF: the first invoice of the selection
row = spark.sql("""SELECT doc_id, via, text FROM IDENTIFIER(:catalog || '.' || :schema || '.parsed_text')
WHERE doc_id LIKE 'invoice-%' ORDER BY doc_id LIMIT 1""", args=A).first()
print(row["doc_id"], "read by", row["via"], "\n")
print(row["text"][:1500])
print(f"\n{n_text} documents with text. Next, 03_chunks_and_index")
