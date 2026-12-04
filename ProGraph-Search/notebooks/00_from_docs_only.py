# Databricks notebook source
# MAGIC %md
# MAGIC # From documents only: no manifest
# MAGIC
# MAGIC **What it does.** Starts from a folder of documents in a volume and nothing else. It lists the files, parses them
# MAGIC to text, decides each document's type from its text, and writes the table `documents` from those three steps
# MAGIC alone. The later notebooks (03 chunks and index, 04 extract fields, 05 resolve to keys, 07 graph, 08 search then
# MAGIC graph) read `documents` and `parsed_text`, so after this one they run unchanged, with `mode = run`.
# MAGIC
# MAGIC It replaces 01 (which loads the manifest) and 02 (which selects documents from the manifest).
# MAGIC
# MAGIC **Reads.** The files under `/Volumes/<catalog>/<schema>/<volume>/<docs_folder>/`, in any folders or none. Nothing
# MAGIC from the kit's `data/` folder.
# MAGIC
# MAGIC **Writes.** `files`, `parsed`, `parsed_text`, `doc_type`, and `documents` (doc_id, type, format, title, date,
# MAGIC file_path).
# MAGIC
# MAGIC **Costs.** `ai_parse_document` on each PDF and Word file, and one model call per document to decide its type.
# MAGIC
# MAGIC **Not covered here, by design.** The manifest, `ground_truth`, `extraction_gold` and `fictional_manifest` are an
# MAGIC answer key. Only a separate measuring step (06) may read them, and the demo does not need it.
# MAGIC
# MAGIC **Run first:** 00_setup (catalog, schema, volume, warehouse, endpoints, wheels). **Run after:** 03, 04, 05, 07, 08,
# MAGIC each with `mode = run` (in `load` mode they read the kit's saved answers instead of working them out).

# COMMAND ----------

dbutils.widgets.text("catalog", "main", "catalog")
dbutils.widgets.text("schema", "prograph_search", "schema")
dbutils.widgets.text("volume", "kit", "volume")
dbutils.widgets.text("docs_folder", "docs", "folder of documents inside the volume")
dbutils.widgets.text("llm_endpoint", "databricks-meta-llama-3-3-70b-instruct", "model endpoint for the type")

CATALOG, SCHEMA, VOLUME = (dbutils.widgets.get(w) for w in ("catalog", "schema", "volume"))
DOCS = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/{dbutils.widgets.get('docs_folder').strip('/')}/"
A = {"catalog": CATALOG, "schema": SCHEMA, "docs": DOCS, "llm": dbutils.widgets.get("llm_endpoint")}
print("documents from", DOCS)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. The files: what is in the folder
# MAGIC
# MAGIC The document id is the file name without its extension; the format is the extension. The date is the file's
# MAGIC modification time, the only date a pile of files carries before anyone reads it.

# COMMAND ----------

spark.sql(r"""
CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :schema || '.files') AS
SELECT regexp_extract(path, '([^/]+)\\.([A-Za-z0-9]+)$', 1) AS doc_id,
       lower(regexp_extract(path, '\\.([A-Za-z0-9]+)$', 1)) AS format,
       path AS file_path, length AS size, modificationTime AS file_date
FROM read_files(:docs, format => 'binaryFile', recursiveFileLookup => true)""", args=A)

display(spark.sql("""SELECT format, count(*) AS files FROM IDENTIFIER(:catalog || '.' || :schema || '.files')
                     GROUP BY format ORDER BY files DESC""", args=A))

dupes = spark.sql("""SELECT doc_id FROM IDENTIFIER(:catalog || '.' || :schema || '.files')
                     GROUP BY doc_id HAVING count(*) > 1""", args=A).count()
assert dupes == 0, f"{dupes} file names occur twice in the folder; a document id must be unique"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Text: `ai_parse_document` for PDF and Word, the text itself for e-mail, HTML and EDI
# MAGIC
# MAGIC The same statements as 02, over every file found in step 1.

# COMMAND ----------

spark.sql(r"""
CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :schema || '.parsed') AS
SELECT regexp_extract(path, '(?i)([^/]+)\\.(pdf|docx)$', 1) AS doc_id, path, ai_parse_document(content) AS parsed
FROM read_files(:docs, format => 'binaryFile', recursiveFileLookup => true)
WHERE lower(path) RLIKE '\\.(pdf|docx)$'""", args=A)

# The parsed form's elements, joined in reading order. to_json and from_json read the output whether the runtime
# returns a VARIANT or a STRUCT.
spark.sql(r"""
CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :schema || '.parsed_text') AS
SELECT doc_id, array_join(transform(from_json(to_json(parsed),
                                              'struct<document:struct<elements:array<struct<content:string>>>>').document.elements,
                                    e -> e.content), '\n\n') AS text, 'ai_parse_document' AS via
FROM IDENTIFIER(:catalog || '.' || :schema || '.parsed')
UNION ALL
SELECT regexp_extract(_metadata.file_path, '(?i)([^/]+)\\.(eml|html|x12)$', 1) AS doc_id,
       CASE WHEN lower(_metadata.file_path) LIKE '%.html' THEN regexp_replace(value, '<[^>]+>', ' ') ELSE value END AS text,
       'text file' AS via
FROM read_files(:docs, format => 'text', wholeText => true, recursiveFileLookup => true)
WHERE lower(_metadata.file_path) RLIKE '\\.(eml|html|x12)$'""", args=A)

unparsed = spark.sql("""SELECT f.doc_id, f.format FROM IDENTIFIER(:catalog || '.' || :schema || '.files') f
                        LEFT ANTI JOIN IDENTIFIER(:catalog || '.' || :schema || '.parsed_text') p USING (doc_id)""", args=A)
print(unparsed.count(), "files with no text (formats other than pdf, docx, eml, html, x12, or a parse that gave none)")
display(unparsed.limit(20))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. The type of each document, decided from its text
# MAGIC
# MAGIC 04 asks different fields of each type, so every document needs one. A real pile is not sorted into folders, so
# MAGIC the type is read from the text: one model call per document, answering with exactly one label from the list
# MAGIC below (the types 04 knows), or `other`. The list is the only place the labels are written.
# MAGIC
# MAGIC `ai_classify` would be simpler, but it takes at most 20 labels and 04 knows 29, so this uses `ai_query` with the
# MAGIC list in the prompt and keeps only an answer that is on the list.

# COMMAND ----------

TYPES = {
    "customer_po": "a purchase order a customer sends",
    "order_ack": "an order acknowledgement or sales order confirmation sent to a customer",
    "invoice": "an invoice sent to a customer",
    "credit_memo": "a credit memo or credit note to a customer",
    "asn": "an advance shipping notice",
    "bill_of_lading": "a bill of lading for sea freight",
    "packing_list": "a packing list",
    "delivery_receipt": "a signed delivery receipt or proof of delivery",
    "return_authorisation": "a return material authorisation (RMA)",
    "complaint_email": "an e-mail complaining about an order",
    "call_log": "a log of calls with a customer or supplier",
    "supplier_quote": "a quotation from a supplier",
    "price_agreement": "a price or supply agreement with a supplier",
    "replenishment_po": "a purchase order the company sends to a supplier",
    "supplier_invoice": "an invoice from a supplier",
    "goods_receipt_note": "a goods receipt note for goods received from a supplier",
    "customer_statement": "a statement of account sent to a customer",
    "dunning_letter": "a payment reminder about an overdue invoice",
    "spec_sheet": "a product specification sheet",
    "account_notes": "account manager notes about a customer",
    "edi_856": "an EDI X12 856 ship notice message",
    "edi_810": "an EDI X12 810 invoice message",
    "demand_letter": "a formal demand for payment before legal action",
    "breach_notice": "a notice of breach of a supply agreement",
    "arbitration_summary": "a summary of an arbitration case",
    "news_item": "a news article",
    "recall_notice": "a product recall notice",
    "trade_advisory": "a trade or customs advisory about tariffs or import measures",
    "insurance_claim": "an insurance claim for lost or damaged cargo",
}
LABELS = "\n".join(f"- {k}: {v}" for k, v in TYPES.items())
PROMPT = ("Classify this business document. Answer with exactly one label from the list and nothing else; "
          "answer other if none fits.\n\nLabels:\n" + LABELS + "\n- other: none of the above\n\nDocument:\n")
A["prompt"] = PROMPT
A["labels"] = list(TYPES) + ["other"]

spark.sql(r"""
CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :schema || '.doc_type') AS
WITH asked AS (
  SELECT doc_id, lower(trim(ai_query(:llm, :prompt || substr(text, 1, 6000)))) AS answer
  FROM IDENTIFIER(:catalog || '.' || :schema || '.parsed_text'))
SELECT doc_id, CASE WHEN array_contains(:labels, regexp_replace(answer, '[^a-z0-9_]', ''))
                    THEN regexp_replace(answer, '[^a-z0-9_]', '') ELSE 'other' END AS type, answer
FROM asked""", args=A)

display(spark.sql("""SELECT type, count(*) AS documents FROM IDENTIFIER(:catalog || '.' || :schema || '.doc_type')
                     GROUP BY type ORDER BY documents DESC""", args=A))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. `documents`: built from steps 1 to 3 only
# MAGIC
# MAGIC The title is the first non-empty line of the text; the date is the file's (step 1). 05 reads both; 05 also
# MAGIC extracts the dates a document prints, which it prefers.

# COMMAND ----------

spark.sql(r"""
CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :schema || '.documents')
COMMENT 'Built from the files alone (00_from_docs_only): no manifest' AS
SELECT f.doc_id, t.type, f.format,
       substr(trim(try_element_at(filter(split(p.text, '\n'), l -> trim(l) <> ''), 1)), 1, 200) AS title,
       CAST(f.file_date AS DATE) AS date, f.file_path
FROM IDENTIFIER(:catalog || '.' || :schema || '.files') f
JOIN IDENTIFIER(:catalog || '.' || :schema || '.parsed_text') p USING (doc_id)
JOIN IDENTIFIER(:catalog || '.' || :schema || '.doc_type') t USING (doc_id)""", args=A)

display(spark.sql("SELECT * FROM IDENTIFIER(:catalog || '.' || :schema || '.documents') ORDER BY doc_id LIMIT 20", args=A))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check: nothing here came from the answer key

# COMMAND ----------

names = {r.tableName for r in spark.sql(f"SHOW TABLES IN {CATALOG}.{SCHEMA}").collect()}
answer_key = sorted(names & {"ground_truth", "extraction_gold", "fictional_manifest", "manifest"})
n = {t: spark.table(f"{CATALOG}.{SCHEMA}.{t}").count() for t in ("files", "parsed_text", "doc_type", "documents")}
other = spark.sql("SELECT count(*) FROM IDENTIFIER(:catalog || '.' || :schema || '.doc_type') WHERE type = 'other'",
                  args=A).first()[0]
print(n, "| typed other:", other)
if answer_key:
    print("Note: answer-key tables exist in this schema from an earlier run:", answer_key,
          "- nothing in this notebook read them; 03, 04, 05, 07 and 08 in mode=run don't either, except 08's expected-answer"
          " cell (line ~412), which you can skip.")
assert n["documents"] > 0 and n["documents"] == n["doc_type"], "every document with text has a type"
print("documents built from the files alone: next, 03_chunks_and_index, then 04, 05, 07, 08 with mode = run")
