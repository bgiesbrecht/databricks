# Databricks notebook source
# MAGIC %md
# MAGIC # 04 Extract fields: what each document prints, read by `ai_extract`
# MAGIC
# MAGIC **What it does.** Reads a fixed set of fields per document type with `ai_extract`, in two passes over the parsed
# MAGIC text: the document's own fields (its number, date, amount, customer or supplier name, order number) into
# MAGIC `extracted`, and the fields the graph needs to link and describe it (customer and vendor numbers, order lines,
# MAGIC event type, port, country and dates, material, reasons) into `extracted_a1`. Notebook 05 resolves them to TPC-H keys.
# MAGIC
# MAGIC **Reads.** `parsed_text` and `documents`.
# MAGIC
# MAGIC **Writes.** `extracted` and `extracted_a1`, one row per (document, field): `doc_id, type, field, value`.
# MAGIC
# MAGIC **The `mode` and `sample` widgets.** `mode = run` calls `ai_extract`; `mode = load` loads the fields the kit
# MAGIC measured (`data/extracted.parquet`, `data/extracted_a1.parquet`) with no model call. `sample = N` reads the first N
# MAGIC documents of each type (and the two Hamburg strike articles) of those `parsed_text` holds; `all` reads them all.
# MAGIC
# MAGIC **Costs.** `mode = run`: up to two `ai_extract` calls per document, about 5,500 for all documents; `sample = 10`
# MAGIC (290 documents, about 530 calls) took 33 minutes on serverless, so expect several hours for all. `mode = load`: no
# MAGIC model calls, under a minute.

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
A = {"catalog": CATALOG, "schema": SCHEMA, "sample": SAMPLE}
print("mode", MODE, "| sample", SAMPLE)

# COMMAND ----------

# The documents this run reads: those with text, every one or the first N of each type and the Hamburg strike articles.
spark.sql("""
CREATE OR REPLACE TEMPORARY VIEW selected AS
SELECT d.doc_id, d.type FROM IDENTIFIER(:catalog || '.' || :schema || '.documents') d
WHERE d.doc_id IN (SELECT doc_id FROM IDENTIFIER(:catalog || '.' || :schema || '.parsed_text'))
QUALIFY :sample = 'all' OR row_number() OVER (PARTITION BY d.type ORDER BY d.doc_id) <= TRY_CAST(:sample AS INT)
     OR d.doc_id IN ('news_item-001', 'news_item-010')""", args=A)
print(spark.table("selected").count(), "documents selected")

# COMMAND ----------

# MAGIC %md
# MAGIC ## The two passes: the fields asked of each document type
# MAGIC
# MAGIC The statements below are the only place the fields are listed; this table is read from them.

# COMMAND ----------

EXTRACT = r"""
CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :schema || '.extracted') AS
WITH x AS (
  SELECT p.doc_id, d.type, CASE d.type
    WHEN 'customer_po' THEN to_json(ai_extract(p.text, array('purchase order number', 'customer name', 'number of order lines')))
    WHEN 'order_ack' THEN to_json(ai_extract(p.text, array('sales order number', 'customer purchase order number', 'customer name', 'order date', 'order total amount', 'number of order lines')))
    WHEN 'invoice' THEN to_json(ai_extract(p.text, array('invoice number', 'sales order number', 'invoice date', 'due date', 'total amount due', 'customer name', 'number of order lines')))
    WHEN 'credit_memo' THEN to_json(ai_extract(p.text, array('credit memo number', 'original invoice number', 'RMA number', 'total credit amount', 'customer name', 'number of credited lines')))
    WHEN 'asn' THEN to_json(ai_extract(p.text, array('shipping notice number', 'sales order number', 'customer name', 'ship date', 'number of lines')))
    WHEN 'bill_of_lading' THEN to_json(ai_extract(p.text, array('bill of lading number', 'vessel name', 'port of loading', 'port of discharge', 'consignee company')))
    WHEN 'packing_list' THEN to_json(ai_extract(p.text, array('shipment reference', 'gross weight in kg', 'number of packages')))
    WHEN 'delivery_receipt' THEN to_json(ai_extract(p.text, array('received by', 'date received', 'customer name', 'number of lines')))
    WHEN 'return_authorisation' THEN to_json(ai_extract(p.text, array('RMA number', 'sales order number', 'customer name', 'date issued', 'number of lines')))
    WHEN 'complaint_email' THEN to_json(ai_extract(p.text, array('sales order number', 'sender name', 'sender\'s company', 'date sent')))
    WHEN 'call_log' THEN to_json(ai_extract(p.text, array('sales order number', 'customer company on the account', 'supplier name', 'date delivered')))
    WHEN 'supplier_quote' THEN to_json(ai_extract(p.text, array('quotation number', 'supplier name', 'quotation date', 'valid until', 'number of items')))
    WHEN 'price_agreement' THEN to_json(ai_extract(p.text, array('agreement number', 'quotation number', 'supplier name')))
    WHEN 'replenishment_po' THEN to_json(ai_extract(p.text, array('purchase order number', 'agreement number', 'supplier name', 'order date', 'order total amount', 'number of items')))
    WHEN 'supplier_invoice' THEN to_json(ai_extract(p.text, array('invoice number', 'buyer purchase order number', 'total amount')))
    WHEN 'goods_receipt_note' THEN to_json(ai_extract(p.text, array('goods receipt number', 'purchase order number', 'date received')))
    WHEN 'customer_statement' THEN to_json(ai_extract(p.text, array('customer name', 'statement date', 'balance due')))
    WHEN 'dunning_letter' THEN to_json(ai_extract(p.text, array('invoice number', 'letter date', 'days overdue')))
    WHEN 'spec_sheet' THEN to_json(ai_extract(p.text, array('product name', 'list price', 'size code')))
    WHEN 'account_notes' THEN to_json(ai_extract(p.text, array('customer name', 'date of call', 'orders in the last 12 months', 'order value in the last 12 months')))
    WHEN 'edi_856' THEN to_json(ai_extract(p.text, array('shipment identification number', 'sales order number', 'purchase order number', 'number of order lines')))
    WHEN 'edi_810' THEN to_json(ai_extract(p.text, array('invoice number', 'sales order number', 'total amount', 'number of order lines')))
    WHEN 'demand_letter' THEN to_json(ai_extract(p.text, array('invoice number', 'amount outstanding', 'due date', 'days overdue', 'pay-by deadline', 'customer name')))
    WHEN 'breach_notice' THEN to_json(ai_extract(p.text, array('agreement number', 'supplier name', 'cure deadline', 'worst delay in days')))
    WHEN 'arbitration_summary' THEN to_json(ai_extract(p.text, array('file number', 'amount claimed', 'date notice served')))
    WHEN 'news_item' THEN to_json(ai_extract(p.text, array('date of the event', 'company named')))
    WHEN 'recall_notice' THEN to_json(ai_extract(p.text, array('recall reference', 'brand', 'date of this document')))
    WHEN 'trade_advisory' THEN to_json(ai_extract(p.text, array('measure number', 'effective date', 'tariff heading')))
    WHEN 'insurance_claim' THEN to_json(ai_extract(p.text, array('claim number', 'bill of lading number', 'amount claimed', 'invoice value')))
  END AS j
  FROM IDENTIFIER(:catalog || '.' || :schema || '.parsed_text') p JOIN IDENTIFIER(:catalog || '.' || :schema || '.documents') d USING (doc_id)
  WHERE p.doc_id IN (SELECT doc_id FROM selected))
SELECT doc_id, type, kv.key AS field, kv.value AS value
FROM x LATERAL VIEW explode(from_json(j, 'map<string,string>')) kv AS key, value"""

EXTRACT_A1 = r"""
CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :schema || '.extracted_a1') AS
WITH x AS (
  SELECT p.doc_id, d.type, CASE d.type
    WHEN 'order_ack' THEN to_json(ai_extract(p.text, array('customer number')))
    WHEN 'invoice' THEN to_json(ai_extract(p.text, array('customer number')))
    WHEN 'credit_memo' THEN to_json(ai_extract(p.text, array('customer number', 'lines (each as line number and item number)', 'reason for the credit')))
    WHEN 'return_authorisation' THEN to_json(ai_extract(p.text, array('customer number', 'lines (each as line number and item number)', 'reason for the return')))
    WHEN 'customer_statement' THEN to_json(ai_extract(p.text, array('customer number')))
    WHEN 'demand_letter' THEN to_json(ai_extract(p.text, array('account number', 'sales order number')))
    WHEN 'dunning_letter' THEN to_json(ai_extract(p.text, array('account number', 'customer name')))
    WHEN 'call_log' THEN to_json(ai_extract(p.text, array('account number', 'log code of the last entry')))
    WHEN 'account_notes' THEN to_json(ai_extract(p.text, array('account number', 'how the customer feels about the relationship')))
    WHEN 'complaint_email' THEN to_json(ai_extract(p.text, array('what the complaint is about')))
    WHEN 'breach_notice' THEN to_json(ai_extract(p.text, array('vendor number', 'order lines (each as order number/line number)')))
    WHEN 'arbitration_summary' THEN to_json(ai_extract(p.text, array('respondent company', 'sales order number', 'invoice number')))
    WHEN 'news_item' THEN to_json(ai_extract(p.text, array('event type', 'country', 'port or city', 'start date of the event', 'expected end date')))
    WHEN 'recall_notice' THEN to_json(ai_extract(p.text, array('material', 'supplied from date', 'supplied to date', 'addressee company', 'order lines (each as order number/line number)')))
    WHEN 'trade_advisory' THEN to_json(ai_extract(p.text, array('country of origin', 'material')))
    WHEN 'bill_of_lading' THEN to_json(ai_extract(p.text, array('carrier', 'sales order number')))
    WHEN 'insurance_claim' THEN to_json(ai_extract(p.text, array('sales order number', 'port of discharge')))
    WHEN 'packing_list' THEN to_json(ai_extract(p.text, array('sales order number')))
    WHEN 'edi_856' THEN to_json(ai_extract(p.text, array('customer number')))
    WHEN 'edi_810' THEN to_json(ai_extract(p.text, array('customer number')))
    WHEN 'goods_receipt_note' THEN to_json(ai_extract(p.text, array('vendor number')))
    WHEN 'price_agreement' THEN to_json(ai_extract(p.text, array('vendor number')))
    WHEN 'replenishment_po' THEN to_json(ai_extract(p.text, array('vendor number')))
    WHEN 'supplier_quote' THEN to_json(ai_extract(p.text, array('vendor number')))
  END AS j
  FROM IDENTIFIER(:catalog || '.' || :schema || '.parsed_text') p JOIN IDENTIFIER(:catalog || '.' || :schema || '.documents') d USING (doc_id)
  WHERE p.doc_id IN (SELECT doc_id FROM selected) AND d.type IN ('order_ack', 'invoice', 'credit_memo', 'return_authorisation', 'customer_statement', 'demand_letter', 'dunning_letter', 'call_log', 'account_notes', 'complaint_email', 'breach_notice', 'arbitration_summary', 'news_item', 'recall_notice', 'trade_advisory', 'bill_of_lading', 'insurance_claim', 'packing_list', 'edi_856', 'edi_810', 'goods_receipt_note', 'price_agreement', 'replenishment_po', 'supplier_quote'))
SELECT doc_id, type, kv.key AS field, kv.value AS value
FROM x LATERAL VIEW explode(from_json(j, 'map<string,string>')) kv AS key, value"""

import re
import pandas as pd

fields = []
for table, stmt in (("extracted", EXTRACT), ("extracted_a1", EXTRACT_A1)):
    for typ, labels in re.findall(r"WHEN '(\w+)' THEN to_json\(ai_extract\(p\.text, array\((.*?)\)\)\)", stmt):
        fields.append((typ, table, ", ".join(re.findall(r"'((?:[^'\\]|\\.)*)'", labels)).replace("\\'", "'")))
display(pd.DataFrame(fields, columns=["type", "into", "fields"]).sort_values(["type", "into"]))

# COMMAND ----------

# MAGIC %md
# MAGIC ## mode = run: `ai_extract`

# COMMAND ----------

if MODE == "run":
    spark.sql(EXTRACT, args=A)
    spark.sql(EXTRACT_A1, args=A)

# COMMAND ----------

# MAGIC %md
# MAGIC ## mode = load: the measured fields, no model calls

# COMMAND ----------

import os, shutil

if MODE == "load":
    DATA, STAGE = os.path.abspath("../data"), f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/data"
    os.makedirs(STAGE, exist_ok=True)
    for name in ("extracted", "extracted_a1"):
        if os.path.exists(f"{DATA}/{name}.parquet"):
            shutil.copy(f"{DATA}/{name}.parquet", f"{STAGE}/{name}.parquet")
        (spark.read.parquet(f"{STAGE}/{name}.parquet").join(spark.table("selected").select("doc_id"), "doc_id", "left_semi")
         .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.{SCHEMA}.{name}"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check: fields per type, and the Hamburg strike's

# COMMAND ----------

by_type = spark.sql("""
WITH e AS (SELECT doc_id, type, field, value, 'extracted' AS t FROM IDENTIFIER(:catalog || '.' || :schema || '.extracted')
           UNION ALL SELECT doc_id, type, field, value, 'extracted_a1' FROM IDENTIFIER(:catalog || '.' || :schema || '.extracted_a1'))
SELECT s.type, count(DISTINCT s.doc_id) AS documents, count_if(e.t = 'extracted') AS extracted_rows,
       count_if(e.t = 'extracted_a1') AS extracted_a1_rows, count_if(e.value IS NOT NULL AND trim(e.value) <> '') AS with_a_value
FROM selected s LEFT JOIN e ON e.doc_id = s.doc_id GROUP BY s.type ORDER BY s.type""", args=A).toPandas()
display(by_type)
assert (by_type.extracted_rows > 0).all(), by_type[by_type.extracted_rows == 0]
assert by_type.with_a_value.sum() > 0.8 * (by_type.extracted_rows + by_type.extracted_a1_rows).sum(), by_type

display(spark.sql("""
SELECT 'extracted' AS t, field, value FROM IDENTIFIER(:catalog || '.' || :schema || '.extracted') WHERE doc_id = 'news_item-010'
UNION ALL SELECT 'extracted_a1', field, value FROM IDENTIFIER(:catalog || '.' || :schema || '.extracted_a1') WHERE doc_id = 'news_item-010'
ORDER BY t, field""", args=A))
print("Next, 05_resolve_to_keys")
