# Databricks notebook source
# MAGIC %md
# MAGIC # 05 Resolve to keys: each document's references as TPC-H keys
# MAGIC
# MAGIC **What it does.** Turns the extracted fields into graph data. It builds the documents' company, person and product
# MAGIC names over TPC-H (the kit invented them from each key, so the names a document prints can be matched back), then
# MAGIC one row per document with its values normalised (numbers, amounts, dates, codes) and every reference it prints
# MAGIC resolved to a TPC-H key: by a **printed key** (an order, customer or vendor number), a **name match** (a customer
# MAGIC or supplier name in the account or vendor book), or a **linked document** (another document that prints the same
# MAGIC invoice, shipment or PO number and names the order).
# MAGIC
# MAGIC **Reads.** `extracted`, `extracted_a1`, `documents`, `parsed_text`, the TPC-H tables, and the kit's word lists and
# MAGIC focus tables (from `data/`).
# MAGIC
# MAGIC **Writes.** The word lists `wl_*` and focus tables `focus_*`; the views `v_customer_names`, `v_supplier_names`,
# MAGIC `v_part_names` and `v_clerk_names`; `customer_ka` (TPC-H customer with its company name and whether it is a key
# MAGIC account), `supplier_n` (supplier with its company name); `a1_roles` (which field gives which column), `a1_values`;
# MAGIC and the two tables the graph maps: `doc_fields` (one row per document) and `doc_lines` (one row per order line a
# MAGIC document names).
# MAGIC
# MAGIC **Costs.** No model calls. A few minutes on serverless: `customer_ka` reads TPC-H's 15 million customers, and
# MAGIC `doc_lines` looks lines up in its 600 million line items.

# COMMAND ----------

dbutils.widgets.text("catalog", "main", "catalog")
dbutils.widgets.text("schema", "prograph_search", "schema")
dbutils.widgets.text("volume", "kit", "volume")
dbutils.widgets.text("tpch", "samples.tpch_sf100", "TPC-H SF100 schema")
dbutils.widgets.text("warehouse_id", "", "serverless SQL warehouse id")

CATALOG, SCHEMA, VOLUME = (dbutils.widgets.get(w) for w in ("catalog", "schema", "volume"))
A = {"catalog": CATALOG, "schema": SCHEMA, "tpch": dbutils.widgets.get("tpch")}

# COMMAND ----------

# MAGIC %md
# MAGIC ## The word lists and focus tables, from `data/`
# MAGIC
# MAGIC The word lists are what the kit drew the names from; the focus tables are the 300 key-account customers, their
# MAGIC orders and lines, and the 60 suppliers the documents were written about.

# COMMAND ----------

import os, shutil

DATA, STAGE = os.path.abspath("../data"), f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/data"
os.makedirs(STAGE, exist_ok=True)
for name in ("wl_customer_root", "wl_supplier_root", "wl_nation_city", "wl_nation_suffix", "wl_nation_tld", "wl_first_name",
             "wl_last_name", "wl_segment_descriptor", "wl_supplier_line", "wl_brand", "wl_manufacturer", "wl_type_grade",
             "wl_container_size", "wl_part_noun", "focus_customers", "focus_suppliers", "focus_orders", "focus_lineitems"):
    if os.path.exists(f"{DATA}/{name}.parquet"):
        shutil.copy(f"{DATA}/{name}.parquet", f"{STAGE}/{name}.parquet")
    (spark.read.parquet(f"{STAGE}/{name}.parquet").write.mode("overwrite").option("overwriteSchema", "true")
     .saveAsTable(f"{CATALOG}.{SCHEMA}.{name}"))
print("word lists and focus tables loaded")

# COMMAND ----------

# MAGIC %md
# MAGIC ## The name views over TPC-H
# MAGIC
# MAGIC Each name is drawn from the word lists by a hash of the key, so it is the same wherever it is computed.

# COMMAND ----------

spark.sql(r"""
CREATE OR REPLACE VIEW IDENTIFIER(:catalog || '.' || :schema || '.v_customer_names') AS
SELECT c.c_custkey,
       r.root || ' ' || d.descriptor || ' ' || sx.suffix                 AS company_name,
       d.industry                                                       AS industry,
       ct.city                                                          AS city,
       fn.name || ' ' || ln.name                                        AS contact_name,
       fn.ascii || '.' || ln.ascii || '@' || lower(r.root) || '-' || replace(lower(d.descriptor), ' ', '-') || t.tld AS contact_email,
       lower(r.root) || '-' || replace(lower(d.descriptor), ' ', '-') || t.tld AS email_domain
FROM IDENTIFIER(:tpch || '.customer') c
JOIN IDENTIFIER(:catalog || '.' || :schema || '.wl_customer_root') r     ON r.idx = pmod(xxhash64(CAST(c.c_custkey AS BIGINT), CAST(1 AS BIGINT)), 400)
JOIN IDENTIFIER(:catalog || '.' || :schema || '.wl_segment_descriptor') d ON d.segment = c.c_mktsegment AND d.idx = pmod(xxhash64(CAST(c.c_custkey AS BIGINT), CAST(2 AS BIGINT)), 8)
JOIN IDENTIFIER(:catalog || '.' || :schema || '.wl_nation_suffix') sx    ON sx.n_nationkey = c.c_nationkey AND sx.idx = pmod(xxhash64(CAST(c.c_custkey AS BIGINT), CAST(3 AS BIGINT)), 3)
JOIN IDENTIFIER(:catalog || '.' || :schema || '.wl_nation_city') ct      ON ct.n_nationkey = c.c_nationkey AND ct.idx = pmod(xxhash64(CAST(c.c_custkey AS BIGINT), CAST(4 AS BIGINT)), 10)
JOIN IDENTIFIER(:catalog || '.' || :schema || '.wl_first_name') fn       ON fn.n_nationkey = c.c_nationkey AND fn.idx = pmod(xxhash64(CAST(c.c_custkey AS BIGINT), CAST(5 AS BIGINT)), 40)
JOIN IDENTIFIER(:catalog || '.' || :schema || '.wl_last_name') ln        ON ln.n_nationkey = c.c_nationkey AND ln.idx = pmod(xxhash64(CAST(c.c_custkey AS BIGINT), CAST(6 AS BIGINT)), 40)
JOIN IDENTIFIER(:catalog || '.' || :schema || '.wl_nation_tld') t        ON t.n_nationkey = c.c_nationkey""", args=A)
spark.sql(r"""
CREATE OR REPLACE VIEW IDENTIFIER(:catalog || '.' || :schema || '.v_supplier_names') AS
SELECT s.s_suppkey,
       r.root || ' ' || l.descriptor || ' ' || sx.suffix                 AS company_name,
       l.specialty                                                      AS specialty,
       ct.city                                                          AS city,
       fn.name || ' ' || ln.name                                        AS account_manager,
       fn.ascii || '.' || ln.ascii || '@' || lower(r.root) || '-' || replace(lower(l.descriptor), ' ', '-') || t.tld AS account_manager_email
FROM IDENTIFIER(:tpch || '.supplier') s
JOIN IDENTIFIER(:catalog || '.' || :schema || '.wl_supplier_root') r     ON r.idx = pmod(xxhash64(CAST(s.s_suppkey AS BIGINT), CAST(11 AS BIGINT)), 300)
JOIN IDENTIFIER(:catalog || '.' || :schema || '.wl_supplier_line') l     ON l.idx = pmod(xxhash64(CAST(s.s_suppkey AS BIGINT), CAST(12 AS BIGINT)), 12)
JOIN IDENTIFIER(:catalog || '.' || :schema || '.wl_nation_suffix') sx    ON sx.n_nationkey = s.s_nationkey AND sx.idx = pmod(xxhash64(CAST(s.s_suppkey AS BIGINT), CAST(13 AS BIGINT)), 3)
JOIN IDENTIFIER(:catalog || '.' || :schema || '.wl_nation_city') ct      ON ct.n_nationkey = s.s_nationkey AND ct.idx = pmod(xxhash64(CAST(s.s_suppkey AS BIGINT), CAST(14 AS BIGINT)), 10)
JOIN IDENTIFIER(:catalog || '.' || :schema || '.wl_first_name') fn       ON fn.n_nationkey = s.s_nationkey AND fn.idx = pmod(xxhash64(CAST(s.s_suppkey AS BIGINT), CAST(15 AS BIGINT)), 40)
JOIN IDENTIFIER(:catalog || '.' || :schema || '.wl_last_name') ln        ON ln.n_nationkey = s.s_nationkey AND ln.idx = pmod(xxhash64(CAST(s.s_suppkey AS BIGINT), CAST(16 AS BIGINT)), 40)
JOIN IDENTIFIER(:catalog || '.' || :schema || '.wl_nation_tld') t        ON t.n_nationkey = s.s_nationkey""", args=A)
spark.sql(r"""
CREATE OR REPLACE VIEW IDENTIFIER(:catalog || '.' || :schema || '.v_part_names') AS
SELECT p.p_partkey,
       b.brand_name || ' ' || g.label || ' ' || lower(split_part(p.p_type, ' ', 2)) || ' ' || lower(split_part(p.p_type, ' ', 3))
         || ' ' || nn.noun || ', size ' || CAST(p.p_size AS STRING) || ', ' || cs.label || ' ' || lower(split_part(p.p_container, ' ', 2)) AS product_name,
       b.brand_name                                                      AS brand_name,
       m.maker_name                                                      AS maker_name,
       lower(split_part(p.p_type, ' ', 2))                               AS finish,
       lower(split_part(p.p_type, ' ', 3))                               AS material,
       nn.noun                                                           AS product_noun
FROM IDENTIFIER(:tpch || '.part') p
JOIN IDENTIFIER(:catalog || '.' || :schema || '.wl_brand') b           ON b.p_brand = p.p_brand
JOIN IDENTIFIER(:catalog || '.' || :schema || '.wl_manufacturer') m    ON m.p_mfgr = p.p_mfgr
JOIN IDENTIFIER(:catalog || '.' || :schema || '.wl_type_grade') g      ON g.word = split_part(p.p_type, ' ', 1)
JOIN IDENTIFIER(:catalog || '.' || :schema || '.wl_container_size') cs ON cs.word = split_part(p.p_container, ' ', 1)
JOIN IDENTIFIER(:catalog || '.' || :schema || '.wl_part_noun') nn      ON nn.idx = pmod(xxhash64(CAST(p.p_partkey AS BIGINT), CAST(21 AS BIGINT)), 16)""", args=A)
spark.sql(r"""
CREATE OR REPLACE VIEW IDENTIFIER(:catalog || '.' || :schema || '.v_clerk_names') AS
SELECT 'Clerk#' || lpad(CAST(k.clerk_no AS STRING), 9, '0')            AS o_clerk,
       fn.name || ' ' || ln.name                                         AS clerk_name,
       fn.ascii || '.' || ln.ascii || '@arvenholt.example'                   AS clerk_email
FROM (SELECT id AS clerk_no FROM range(1, 100001)) k
JOIN IDENTIFIER(:catalog || '.' || :schema || '.wl_first_name') fn ON fn.n_nationkey = 24 AND fn.idx = pmod(xxhash64(CAST(k.clerk_no AS BIGINT), CAST(31 AS BIGINT)), 40)
JOIN IDENTIFIER(:catalog || '.' || :schema || '.wl_last_name') ln  ON ln.n_nationkey = 24 AND ln.idx = pmod(xxhash64(CAST(k.clerk_no AS BIGINT), CAST(32 AS BIGINT)), 40)""", args=A)

# COMMAND ----------

# MAGIC %md
# MAGIC ## The customers and suppliers with their names

# COMMAND ----------

# The customer and supplier tables with their names, for the mapping; a customer of the focus set is a key account.
spark.sql(r"""
CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :schema || '.customer_ka') AS
SELECT c.*, v.company_name, f.c_custkey IS NOT NULL AS key_account
FROM IDENTIFIER(:tpch || '.customer') c JOIN IDENTIFIER(:catalog || '.' || :schema || '.v_customer_names') v ON v.c_custkey = c.c_custkey
LEFT JOIN IDENTIFIER(:catalog || '.' || :schema || '.focus_customers') f ON f.c_custkey = c.c_custkey""", args=A)

spark.sql(r"""
CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :schema || '.supplier_n') AS
SELECT s.*, v.company_name FROM IDENTIFIER(:tpch || '.supplier') s JOIN IDENTIFIER(:catalog || '.' || :schema || '.v_supplier_names') v ON v.s_suppkey = s.s_suppkey""", args=A)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Which field gives which column

# COMMAND ----------

# Which extracted field gives which column, per document type (lowest prio wins).
spark.sql(r"""
CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :schema || '.a1_roles') AS
SELECT * FROM (VALUES
  ('customer_po', 'purchase order number', 'doc_number', 1),
  ('order_ack', 'sales order number', 'doc_number', 1),
  ('invoice', 'invoice number', 'doc_number', 1),
  ('credit_memo', 'credit memo number', 'doc_number', 1),
  ('asn', 'shipping notice number', 'doc_number', 1),
  ('bill_of_lading', 'bill of lading number', 'doc_number', 1),
  ('packing_list', 'shipment reference', 'doc_number', 1),
  ('return_authorisation', 'RMA number', 'doc_number', 1),
  ('supplier_quote', 'quotation number', 'doc_number', 1),
  ('price_agreement', 'agreement number', 'doc_number', 1),
  ('replenishment_po', 'purchase order number', 'doc_number', 1),
  ('supplier_invoice', 'invoice number', 'doc_number', 1),
  ('goods_receipt_note', 'goods receipt number', 'doc_number', 1),
  ('edi_856', 'shipment identification number', 'doc_number', 1),
  ('edi_810', 'invoice number', 'doc_number', 1),
  ('arbitration_summary', 'file number', 'doc_number', 1),
  ('recall_notice', 'recall reference', 'doc_number', 1),
  ('trade_advisory', 'measure number', 'doc_number', 1),
  ('insurance_claim', 'claim number', 'doc_number', 1),
  ('breach_notice', 'agreement number', 'doc_number', 1),
  ('order_ack', 'order date', 'doc_date', 1),
  ('invoice', 'invoice date', 'doc_date', 1),
  ('asn', 'ship date', 'doc_date', 1),
  ('delivery_receipt', 'date received', 'doc_date', 1),
  ('return_authorisation', 'date issued', 'doc_date', 1),
  ('complaint_email', 'date sent', 'doc_date', 1),
  ('supplier_quote', 'quotation date', 'doc_date', 1),
  ('replenishment_po', 'order date', 'doc_date', 1),
  ('goods_receipt_note', 'date received', 'doc_date', 1),
  ('customer_statement', 'statement date', 'doc_date', 1),
  ('dunning_letter', 'letter date', 'doc_date', 1),
  ('account_notes', 'date of call', 'doc_date', 1),
  ('arbitration_summary', 'date notice served', 'doc_date', 1),
  ('recall_notice', 'date of this document', 'doc_date', 1),
  ('order_ack', 'order total amount', 'amount', 1),
  ('invoice', 'total amount due', 'amount', 1),
  ('credit_memo', 'total credit amount', 'amount', 1),
  ('replenishment_po', 'order total amount', 'amount', 1),
  ('supplier_invoice', 'total amount', 'amount', 1),
  ('customer_statement', 'balance due', 'amount', 1),
  ('edi_810', 'total amount', 'amount', 1),
  ('demand_letter', 'amount outstanding', 'amount', 1),
  ('arbitration_summary', 'amount claimed', 'amount', 1),
  ('insurance_claim', 'amount claimed', 'amount', 1),
  ('account_notes', 'order value in the last 12 months', 'amount', 1),
  ('arbitration_summary', 'amount claimed', 'amount_claimed', 1),
  ('insurance_claim', 'amount claimed', 'amount_claimed', 1),
  ('demand_letter', 'amount outstanding', 'amount_claimed', 1),
  ('arbitration_summary', 'sales order number', 'order_no', 1),
  ('asn', 'sales order number', 'order_no', 1),
  ('bill_of_lading', 'sales order number', 'order_no', 1),
  ('call_log', 'sales order number', 'order_no', 1),
  ('complaint_email', 'sales order number', 'order_no', 1),
  ('demand_letter', 'sales order number', 'order_no', 1),
  ('edi_810', 'sales order number', 'order_no', 1),
  ('edi_856', 'sales order number', 'order_no', 1),
  ('insurance_claim', 'sales order number', 'order_no', 1),
  ('invoice', 'sales order number', 'order_no', 1),
  ('packing_list', 'sales order number', 'order_no', 1),
  ('return_authorisation', 'sales order number', 'order_no', 1),
  ('order_ack', 'sales order number', 'order_no', 1),
  ('credit_memo', 'customer number', 'cust_no', 1),
  ('customer_statement', 'customer number', 'cust_no', 1),
  ('edi_810', 'customer number', 'cust_no', 1),
  ('edi_856', 'customer number', 'cust_no', 1),
  ('invoice', 'customer number', 'cust_no', 1),
  ('order_ack', 'customer number', 'cust_no', 1),
  ('return_authorisation', 'customer number', 'cust_no', 1),
  ('account_notes', 'account number', 'cust_no', 1),
  ('call_log', 'account number', 'cust_no', 1),
  ('demand_letter', 'account number', 'cust_no', 1),
  ('dunning_letter', 'account number', 'cust_no', 1),
  ('account_notes', 'customer name', 'cust_name', 1),
  ('asn', 'customer name', 'cust_name', 1),
  ('bill_of_lading', 'consignee company', 'cust_name', 1),
  ('call_log', 'customer company on the account', 'cust_name', 1),
  ('complaint_email', 'sender\'s company', 'cust_name', 1),
  ('credit_memo', 'customer name', 'cust_name', 1),
  ('customer_po', 'customer name', 'cust_name', 1),
  ('customer_statement', 'customer name', 'cust_name', 1),
  ('delivery_receipt', 'customer name', 'cust_name', 1),
  ('demand_letter', 'customer name', 'cust_name', 1),
  ('dunning_letter', 'customer name', 'cust_name', 1),
  ('invoice', 'customer name', 'cust_name', 1),
  ('order_ack', 'customer name', 'cust_name', 1),
  ('recall_notice', 'addressee company', 'cust_name', 1),
  ('return_authorisation', 'customer name', 'cust_name', 1),
  ('breach_notice', 'vendor number', 'vend_no', 1),
  ('goods_receipt_note', 'vendor number', 'vend_no', 1),
  ('price_agreement', 'vendor number', 'vend_no', 1),
  ('replenishment_po', 'vendor number', 'vend_no', 1),
  ('supplier_quote', 'vendor number', 'vend_no', 1),
  ('breach_notice', 'supplier name', 'supp_name', 1),
  ('call_log', 'supplier name', 'supp_name', 1),
  ('price_agreement', 'supplier name', 'supp_name', 1),
  ('replenishment_po', 'supplier name', 'supp_name', 1),
  ('supplier_quote', 'supplier name', 'supp_name', 1),
  ('news_item', 'company named', 'party_name', 1),
  ('arbitration_summary', 'respondent company', 'party_name', 1),
  ('breach_notice', 'order lines (each as order number/line number)', 'lines_ol', 1),
  ('recall_notice', 'order lines (each as order number/line number)', 'lines_ol', 1),
  ('call_log', 'sales order number', 'lines_ol', 2),
  ('credit_memo', 'lines (each as line number and item number)', 'lines_li', 1),
  ('return_authorisation', 'lines (each as line number and item number)', 'lines_li', 1),
  ('credit_memo', 'original invoice number', 'ref_invoice', 1),
  ('demand_letter', 'invoice number', 'ref_invoice', 1),
  ('dunning_letter', 'invoice number', 'ref_invoice', 1),
  ('arbitration_summary', 'invoice number', 'ref_invoice', 1),
  ('order_ack', 'customer purchase order number', 'ref_po', 1),
  ('edi_856', 'purchase order number', 'ref_po', 1),
  ('news_item', 'event type', 'event_type', 1),
  ('news_item', 'country', 'country', 1),
  ('trade_advisory', 'country of origin', 'country', 1),
  ('news_item', 'port or city', 'port', 1),
  ('bill_of_lading', 'port of discharge', 'port', 1),
  ('insurance_claim', 'port of discharge', 'port', 1),
  ('news_item', 'start date of the event', 'event_start', 1),
  ('news_item', 'date of the event', 'event_start', 2),
  ('news_item', 'expected end date', 'event_end', 1),
  ('bill_of_lading', 'carrier', 'carrier', 1),
  ('bill_of_lading', 'vessel name', 'vessel', 1),
  ('call_log', 'log code of the last entry', 'complaint_code', 1),
  ('complaint_email', 'what the complaint is about', 'complaint', 1),
  ('account_notes', 'how the customer feels about the relationship', 'sentiment', 1),
  ('credit_memo', 'reason for the credit', 'reason', 1),
  ('return_authorisation', 'reason for the return', 'reason', 1),
  ('recall_notice', 'material', 'material', 1),
  ('trade_advisory', 'material', 'material', 1),
  ('recall_notice', 'brand', 'brand', 1),
  ('recall_notice', 'supplied from date', 'period_from', 1),
  ('recall_notice', 'supplied to date', 'period_to', 1),
  ('trade_advisory', 'effective date', 'effective_date', 1),
  ('breach_notice', 'cure deadline', 'deadline', 1),
  ('demand_letter', 'pay-by deadline', 'deadline', 1)
) AS r(type, field, role, prio)""", args=A)

# The extracted values by role, one row per (document, role, field); empty answers dropped.
spark.sql(r"""
CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :schema || '.a1_values') AS
SELECT e.doc_id, e.type, r.role, r.prio, trim(e.value) AS value
FROM (SELECT doc_id, type, field, value FROM IDENTIFIER(:catalog || '.' || :schema || '.extracted')
      UNION ALL SELECT doc_id, type, field, value FROM IDENTIFIER(:catalog || '.' || :schema || '.extracted_a1')) e
JOIN IDENTIFIER(:catalog || '.' || :schema || '.a1_roles') r ON r.type = e.type AND r.field = e.field
WHERE e.value IS NOT NULL AND trim(e.value) <> '' AND lower(trim(e.value)) NOT IN ('null', 'none', 'n/a', 'not stated')""", args=A)

display(spark.sql("""SELECT role, count(DISTINCT type) AS types, array_join(sort_array(collect_set(type)), ', ') AS from_types
FROM IDENTIFIER(:catalog || '.' || :schema || '.a1_roles') GROUP BY role ORDER BY role""", args=A))

# COMMAND ----------

# MAGIC %md
# MAGIC ## `doc_fields`: one row per document, its references resolved
# MAGIC
# MAGIC - **Orders:** the printed number when it names an order; else a document that prints the same invoice, shipment or
# MAGIC   customer PO number (a linked document).
# MAGIC - **Customers:** the printed customer or account number; else the name in the account book (the order's customer
# MAGIC   first when several share the name); else the order's customer.
# MAGIC - **Suppliers:** the printed vendor number; else the name in the vendor book, where several share it the one that
# MAGIC   supplies a line of the document's order, else the one in the document's city, else the one another document
# MAGIC   names by vendor number.
# MAGIC
# MAGIC Dates are read in any of the forms the documents print (`parse_date`); the legacy time parser policy is set to
# MAGIC CORRECTED so that a form that does not match returns NULL instead of an error.

# COMMAND ----------

spark.sql("SET LEGACY_TIME_PARSER_POLICY = CORRECTED")
spark.sql(r"""
CREATE OR REPLACE TEMPORARY FUNCTION parse_date(s STRING) RETURNS DATE RETURN coalesce(
  CAST(try_to_timestamp(regexp_replace(s, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'yyyy-MM-dd') AS DATE),
  CAST(try_to_timestamp(regexp_replace(s, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'MMMM d, yyyy') AS DATE),
  CAST(try_to_timestamp(regexp_replace(s, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'MMM. d, yyyy') AS DATE),
  CAST(try_to_timestamp(regexp_replace(s, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'MMM d, yyyy') AS DATE),
  CAST(try_to_timestamp(regexp_replace(s, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'M/d/yyyy') AS DATE),
  CAST(try_to_timestamp(regexp_replace(s, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'd.M.yyyy') AS DATE),
  CAST(try_to_timestamp(regexp_replace(s, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'd/M/yyyy') AS DATE),
  CAST(try_to_timestamp(regexp_replace(s, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'yyyy/MM/dd') AS DATE),
  CAST(try_to_timestamp(regexp_replace(s, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'd MMMM yyyy') AS DATE),
  CAST(try_to_timestamp(regexp_replace(s, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'yyyyMMdd') AS DATE),
  CAST(try_to_timestamp(regexp_extract(s, '([0-9]{1,2} [A-Za-z]{3} [0-9]{4})', 1), 'd MMM yyyy') AS DATE))""")

spark.sql(r"""
CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :schema || '.doc_fields') AS
WITH r AS (
  SELECT d.doc_id, d.type, d.title, d.date AS file_date,
         min_by(f.value, f.prio) FILTER (WHERE f.role = 'doc_number') AS doc_number,
         min_by(f.value, f.prio) FILTER (WHERE f.role = 'doc_date') AS doc_date,
         min_by(f.value, f.prio) FILTER (WHERE f.role = 'amount') AS amount,
         min_by(f.value, f.prio) FILTER (WHERE f.role = 'amount_claimed') AS amount_claimed,
         min_by(f.value, f.prio) FILTER (WHERE f.role = 'order_no') AS order_no,
         min_by(f.value, f.prio) FILTER (WHERE f.role = 'cust_no') AS cust_no,
         min_by(f.value, f.prio) FILTER (WHERE f.role = 'cust_name') AS cust_name,
         min_by(f.value, f.prio) FILTER (WHERE f.role = 'vend_no') AS vend_no,
         min_by(f.value, f.prio) FILTER (WHERE f.role = 'supp_name') AS supp_name,
         min_by(f.value, f.prio) FILTER (WHERE f.role = 'party_name') AS party_name,
         min_by(f.value, f.prio) FILTER (WHERE f.role = 'lines_ol') AS lines_ol,
         min_by(f.value, f.prio) FILTER (WHERE f.role = 'lines_li') AS lines_li,
         min_by(f.value, f.prio) FILTER (WHERE f.role = 'ref_invoice') AS ref_invoice,
         min_by(f.value, f.prio) FILTER (WHERE f.role = 'ref_po') AS ref_po,
         min_by(f.value, f.prio) FILTER (WHERE f.role = 'event_type') AS event_type,
         min_by(f.value, f.prio) FILTER (WHERE f.role = 'country') AS country,
         min_by(f.value, f.prio) FILTER (WHERE f.role = 'port') AS port,
         min_by(f.value, f.prio) FILTER (WHERE f.role = 'event_start') AS event_start,
         min_by(f.value, f.prio) FILTER (WHERE f.role = 'event_end') AS event_end,
         min_by(f.value, f.prio) FILTER (WHERE f.role = 'carrier') AS carrier,
         min_by(f.value, f.prio) FILTER (WHERE f.role = 'vessel') AS vessel,
         min_by(f.value, f.prio) FILTER (WHERE f.role = 'complaint_code') AS complaint_code,
         min_by(f.value, f.prio) FILTER (WHERE f.role = 'complaint') AS complaint,
         min_by(f.value, f.prio) FILTER (WHERE f.role = 'sentiment') AS sentiment,
         min_by(f.value, f.prio) FILTER (WHERE f.role = 'reason') AS reason,
         min_by(f.value, f.prio) FILTER (WHERE f.role = 'material') AS material,
         min_by(f.value, f.prio) FILTER (WHERE f.role = 'brand') AS brand,
         min_by(f.value, f.prio) FILTER (WHERE f.role = 'period_from') AS period_from,
         min_by(f.value, f.prio) FILTER (WHERE f.role = 'period_to') AS period_to,
         min_by(f.value, f.prio) FILTER (WHERE f.role = 'effective_date') AS effective_date,
         min_by(f.value, f.prio) FILTER (WHERE f.role = 'deadline') AS deadline
  FROM IDENTIFIER(:catalog || '.' || :schema || '.documents') d LEFT JOIN IDENTIFIER(:catalog || '.' || :schema || '.a1_values') f ON f.doc_id = d.doc_id
  WHERE d.doc_id IN (SELECT doc_id FROM IDENTIFIER(:catalog || '.' || :schema || '.parsed_text'))
  GROUP BY d.doc_id, d.type, d.title, d.date),
n AS (  -- normalised: numbers, DECIMAL(12,2) amounts, DATE dates, upper-case codes, folded names
  SELECT r.*,
         -- a sales order number is digits, bare or after SO / S/O; a value with another letter prefix (a customer
         -- number C00651307 or a PO-95-51261 read as the order) is not taken for one
         TRY_CAST(regexp_extract(upper(trim(r.order_no)), '^(S/?O)?[^A-Z0-9]*([0-9]{5,})', 2) AS BIGINT) AS order_cand,
         TRY_CAST(regexp_replace(r.cust_no, '[^0-9]', '') AS BIGINT) AS custno_cand,
         TRY_CAST(regexp_replace(r.vend_no, '[^0-9]', '') AS BIGINT) AS vendno_cand,
         regexp_replace(lower(r.cust_name), '[^a-z0-9]', '') AS cust_name_n,
         regexp_replace(lower(r.supp_name), '[^a-z0-9]', '') AS supp_name_n,
         regexp_replace(lower(r.party_name), '[^a-z0-9]', '') AS party_name_n,
         regexp_replace(upper(r.doc_number), '[^A-Z0-9]', '') AS doc_number_n,
         regexp_replace(upper(r.ref_invoice), '[^A-Z0-9]', '') AS ref_invoice_n,
         regexp_replace(upper(r.ref_po), '[^A-Z0-9]', '') AS ref_po_n,
         CAST(CASE WHEN r.type = 'edi_810' AND r.amount NOT LIKE '%.%' THEN TRY_CAST(regexp_replace(r.amount, '[^0-9]', '') AS DECIMAL(20,0)) / 100 ELSE TRY_CAST(regexp_replace(r.amount, '[^0-9.]', '') AS DECIMAL(20,2)) END AS DECIMAL(12,2)) AS amount_n,
         CAST(CASE WHEN r.type = 'edi_810' AND r.amount_claimed NOT LIKE '%.%' THEN TRY_CAST(regexp_replace(r.amount_claimed, '[^0-9]', '') AS DECIMAL(20,0)) / 100 ELSE TRY_CAST(regexp_replace(r.amount_claimed, '[^0-9.]', '') AS DECIMAL(20,2)) END AS DECIMAL(12,2)) AS amount_claimed_n,
         coalesce(parse_date(r.doc_date), CAST(r.file_date AS DATE)) AS doc_date_n,
         CASE WHEN parse_date(r.doc_date) IS NOT NULL THEN 'extracted' ELSE 'file' END AS doc_date_from,
         parse_date(r.event_start) AS event_start_n,
         parse_date(r.event_end) AS event_end_n,
         parse_date(r.period_from) AS period_from_n,
         parse_date(r.period_to) AS period_to_n,
         parse_date(r.effective_date) AS effective_date_n,
         parse_date(r.deadline) AS deadline_n,
         nullif(upper(regexp_extract(lower(r.material), '(steel|copper|brass|tin|nickel)', 1)), '') AS material_n,
         CASE r.type WHEN 'recall_notice' THEN 'recall' WHEN 'trade_advisory' THEN 'import licence measure'
                     ELSE lower(trim(r.event_type)) END AS event_type_n,
         upper(trim(r.complaint_code)) AS complaint_code_n
  FROM r),
-- The account book (the kit's focus customers) and the vendor book (the suppliers of their order lines), by folded name.
acct_book AS (SELECT v.c_custkey, regexp_replace(lower(v.company_name), '[^a-z0-9]', '') AS nm
              FROM IDENTIFIER(:catalog || '.' || :schema || '.v_customer_names') v JOIN IDENTIFIER(:catalog || '.' || :schema || '.focus_customers') f ON f.c_custkey = v.c_custkey),
vend_book AS (SELECT v.s_suppkey, regexp_replace(lower(v.company_name), '[^a-z0-9]', '') AS nm, lower(v.city) AS city FROM IDENTIFIER(:catalog || '.' || :schema || '.v_supplier_names') v
              WHERE v.s_suppkey IN (SELECT l_suppkey FROM IDENTIFIER(:catalog || '.' || :schema || '.focus_lineitems') UNION SELECT s_suppkey FROM IDENTIFIER(:catalog || '.' || :schema || '.focus_suppliers'))),
-- Suppliers some document names by vendor number: the tiebreak when several in the vendor book share a name.
known_supp AS (SELECT DISTINCT s.s_suppkey FROM n JOIN IDENTIFIER(:tpch || '.supplier') s ON s.s_suppkey = n.vendno_cand),
-- Orders: the printed number when it names an order; else a document that prints the same invoice, shipment or
-- customer PO number.
o1 AS (SELECT n.*, o.o_orderkey AS order_printed, o.o_custkey AS order_cust_printed
       FROM n LEFT JOIN IDENTIFIER(:tpch || '.orders') o ON o.o_orderkey = n.order_cand),
links AS (SELECT doc_id, k FROM (SELECT doc_id, doc_number_n AS k FROM o1 UNION ALL SELECT doc_id, ref_invoice_n FROM o1
                                 UNION ALL SELECT doc_id, ref_po_n FROM o1) x
          WHERE length(k) >= 6),
linked AS (SELECT a.doc_id, min(b.order_printed) AS order_linked, min(b.doc_id) AS linked_doc
           FROM links a JOIN links l2 ON l2.k = a.k AND l2.doc_id <> a.doc_id JOIN o1 b ON b.doc_id = l2.doc_id
           WHERE b.order_printed IS NOT NULL GROUP BY a.doc_id),
o2 AS (SELECT o1.*, coalesce(o1.order_printed, lk.order_linked) AS order_key, lk.linked_doc,
              CASE WHEN o1.order_printed IS NOT NULL THEN 'printed key' WHEN lk.order_linked IS NOT NULL THEN 'linked document'
                   WHEN o1.order_no IS NOT NULL THEN 'unresolved' END AS order_method
       FROM o1 LEFT JOIN linked lk ON lk.doc_id = o1.doc_id),
o3 AS (SELECT o2.*, o.o_custkey AS order_cust FROM o2 LEFT JOIN IDENTIFIER(:tpch || '.orders') o ON o.o_orderkey = o2.order_key),
-- Customers: the printed customer or account number; else the name in the account book (the order's customer first
-- when several share the name); else the order's customer.
cn AS (SELECT o3.doc_id, count(a.c_custkey) AS n_cand, max(CASE WHEN a.c_custkey = o3.order_cust THEN a.c_custkey END) AS by_order,
              min(a.c_custkey) AS one
       FROM o3 JOIN acct_book a ON a.nm = coalesce(o3.cust_name_n, o3.party_name_n) GROUP BY o3.doc_id),
c1 AS (SELECT o3.*, c.c_custkey AS cust_printed,
              CASE WHEN cn.by_order IS NOT NULL THEN cn.by_order WHEN cn.n_cand = 1 THEN cn.one END AS cust_by_name, cn.n_cand AS cust_name_candidates
       FROM o3 LEFT JOIN IDENTIFIER(:tpch || '.customer') c ON c.c_custkey = o3.custno_cand LEFT JOIN cn ON cn.doc_id = o3.doc_id),
-- Suppliers: the printed vendor number; else the name in the vendor book, where several share it the one that
-- supplies a line of the document's order, else the one in the document's city, else the one another document
-- names by vendor number.
order_supp AS (SELECT DISTINCT c1.doc_id, l.l_suppkey FROM c1 JOIN IDENTIFIER(:tpch || '.lineitem') l ON l.l_orderkey = c1.order_key),
sn AS (SELECT c1.doc_id, count(b.s_suppkey) AS n_cand, min(b.s_suppkey) AS one,
              count(os.l_suppkey) AS n_ord, min(os.l_suppkey) AS ord_one,
              count(CASE WHEN b.city = lower(trim(c1.port)) THEN 1 END) AS n_city, min(CASE WHEN b.city = lower(trim(c1.port)) THEN b.s_suppkey END) AS city_one,
              count(k.s_suppkey) AS n_known, min(k.s_suppkey) AS known_one
       FROM c1 JOIN vend_book b ON b.nm = coalesce(c1.supp_name_n, c1.party_name_n)
       LEFT JOIN order_supp os ON os.doc_id = c1.doc_id AND os.l_suppkey = b.s_suppkey
       LEFT JOIN known_supp k ON k.s_suppkey = b.s_suppkey GROUP BY c1.doc_id),
s1 AS (SELECT c1.*, s.s_suppkey AS supp_printed,
              CASE WHEN sn.n_cand = 1 THEN sn.one WHEN sn.n_ord = 1 THEN sn.ord_one WHEN sn.n_city = 1 THEN sn.city_one
                   WHEN sn.n_known = 1 THEN sn.known_one END AS supp_by_name,
              sn.n_cand AS supp_name_candidates
       FROM c1 LEFT JOIN IDENTIFIER(:tpch || '.supplier') s ON s.s_suppkey = c1.vendno_cand LEFT JOIN sn ON sn.doc_id = c1.doc_id),
res AS (
  SELECT s1.*,
         coalesce(cust_printed, cust_by_name, order_cust) AS cust_key,
         CASE WHEN cust_printed IS NOT NULL THEN 'printed key' WHEN cust_by_name IS NOT NULL THEN 'name match'
              WHEN order_cust IS NOT NULL THEN 'via order'
              WHEN cust_no IS NOT NULL OR cust_name IS NOT NULL THEN 'unresolved' END AS cust_method,
         coalesce(supp_printed, supp_by_name) AS supp_key,
         CASE WHEN supp_printed IS NOT NULL THEN 'printed key' WHEN supp_by_name IS NOT NULL THEN 'name match'
              WHEN vend_no IS NOT NULL OR supp_name IS NOT NULL THEN 'unresolved' END AS supp_method,
         CASE WHEN party_name IS NULL THEN NULL WHEN (cust_name IS NULL AND cust_by_name IS NOT NULL) OR supp_by_name IS NOT NULL
              THEN 'name match' ELSE 'unresolved' END AS party_method
  FROM s1)
SELECT res.doc_id, res.type AS doc_type, CAST(res.doc_date_n AS DATE) AS doc_date, res.doc_date_from, res.title,
       res.doc_number, res.ref_invoice,
       res.order_no AS order_printed_as, res.order_key, res.order_method, res.linked_doc,
       res.cust_no AS cust_no_printed_as, coalesce(res.cust_name, res.party_name) AS cust_name_printed_as, res.cust_key, res.cust_method,
       res.cust_name_candidates,
       res.vend_no AS vend_no_printed_as, coalesce(res.supp_name, res.party_name) AS supp_name_printed_as, res.supp_key, res.supp_method,
       res.supp_name_candidates, res.party_name, res.party_method,
       res.cust_key IS NOT NULL AND res.order_cust IS NOT NULL AND res.cust_key <> res.order_cust AS cust_order_conflict,
       -- resolved: every reference the document names found its key (NULL when it names none); method: how its
       -- customer, else supplier, else order, else named party was found.
       CASE WHEN 'unresolved' IN (coalesce(res.order_method, '-'), coalesce(res.cust_method, '-'), coalesce(res.supp_method, '-'),
                                  coalesce(res.party_method, '-')) THEN false
            WHEN coalesce(res.order_method, res.cust_method, res.supp_method, res.party_method) IS NOT NULL THEN true END AS resolved,
       coalesce(CASE WHEN res.cust_method <> 'via order' THEN res.cust_method END, res.supp_method, res.order_method, res.party_method,
                res.cust_method, 'none') AS method,
       res.amount_n AS amount, res.amount_claimed_n AS amount_claimed,
       res.event_type_n AS event_type, nat.n_nationkey AS event_nation_key, res.country AS country_printed_as, res.port,
       CAST(res.event_start_n AS DATE) AS event_start, CAST(res.event_end_n AS DATE) AS event_end,
       res.material_n AS material, b.p_brand AS brand, res.brand AS brand_printed_as,
       CAST(res.period_from_n AS DATE) AS period_from, CAST(res.period_to_n AS DATE) AS period_to,
       CAST(res.effective_date_n AS DATE) AS effective_date, CAST(res.deadline_n AS DATE) AS deadline,
       res.carrier, res.vessel, res.complaint_code_n AS complaint_code, res.complaint, res.sentiment, res.reason
FROM res
LEFT JOIN IDENTIFIER(:tpch || '.nation') nat ON nat.n_name = upper(trim(res.country))
LEFT JOIN IDENTIFIER(:catalog || '.' || :schema || '.wl_brand') b ON regexp_replace(lower(b.brand_name), '[^a-z0-9]', '') = regexp_replace(lower(res.brand), '[^a-z0-9]', '')""", args=A)

# COMMAND ----------

# MAGIC %md
# MAGIC ## `doc_lines`: the order lines a document names
# MAGIC
# MAGIC "Order/line" pairs, or "line, item" pairs read against the document's order (or, with no order, against its
# MAGIC customer's orders).

# COMMAND ----------

spark.sql(r"""
CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :schema || '.doc_lines') AS
WITH ol AS (
  SELECT doc_id, m FROM (SELECT f.doc_id, explode(regexp_extract_all(f.lines_ol, '[0-9]{5,}[ ]*/[ ]*[0-9]{1,2}', 0)) AS m
                         FROM (SELECT doc_id, min_by(value, prio) AS lines_ol FROM IDENTIFIER(:catalog || '.' || :schema || '.a1_values') WHERE role = 'lines_ol' GROUP BY doc_id) f) x),
li AS (
  SELECT doc_id, m FROM (SELECT f.doc_id, explode(regexp_extract_all(f.lines_li, '[0-9]{1,2}[^0-9]{1,30}?[0-9]{7,8}', 0)) AS m
                         FROM (SELECT doc_id, min_by(value, prio) AS lines_li FROM IDENTIFIER(:catalog || '.' || :schema || '.a1_values') WHERE role = 'lines_li' GROUP BY doc_id) f) x),
olk AS (SELECT ol.doc_id, ol.m, TRY_CAST(regexp_extract(ol.m, '([0-9]{5,})', 1) AS BIGINT) AS o,
               TRY_CAST(regexp_extract(ol.m, '/[ ]*([0-9]{1,2})', 1) AS BIGINT) AS ln FROM ol),
lik AS (SELECT li.doc_id, li.m, TRY_CAST(regexp_extract(li.m, '^([0-9]{1,2})', 1) AS BIGINT) AS ln,
               TRY_CAST(regexp_extract(li.m, '([0-9]{7,8})$', 1) AS BIGINT) AS item, df.order_key, df.cust_key
        FROM li JOIN IDENTIFIER(:catalog || '.' || :schema || '.doc_fields') df ON df.doc_id = li.doc_id),
lik_by_order AS (SELECT lik.doc_id, lik.m, l.l_orderkey, l.l_linenumber
                 FROM lik JOIN IDENTIFIER(:tpch || '.lineitem') l ON l.l_orderkey = lik.order_key AND l.l_linenumber = lik.ln AND l.l_partkey = lik.item),
lik_by_cust AS (SELECT lik.doc_id, lik.m, l.l_orderkey, l.l_linenumber
                FROM lik JOIN IDENTIFIER(:tpch || '.lineitem') l ON l.l_linenumber = lik.ln AND l.l_partkey = lik.item
                JOIN IDENTIFIER(:tpch || '.orders') o ON o.o_orderkey = l.l_orderkey AND o.o_custkey = lik.cust_key
                WHERE lik.order_key IS NULL),
lik_res AS (SELECT * FROM lik_by_order UNION ALL SELECT * FROM lik_by_cust)
SELECT olk.doc_id, olk.m AS printed_as, l.l_orderkey, l.l_linenumber, l.l_orderkey IS NOT NULL AS resolved,
       CASE WHEN l.l_orderkey IS NOT NULL THEN 'printed key' ELSE 'unresolved' END AS method
FROM olk LEFT JOIN IDENTIFIER(:tpch || '.lineitem') l ON l.l_orderkey = olk.o AND l.l_linenumber = olk.ln
UNION ALL
SELECT lik.doc_id, lik.m, r.l_orderkey, r.l_linenumber, r.l_orderkey IS NOT NULL,
       CASE WHEN r.l_orderkey IS NOT NULL THEN 'printed key' ELSE 'unresolved' END
FROM lik LEFT JOIN lik_res r ON r.doc_id = lik.doc_id AND r.m = lik.m""", args=A)

# COMMAND ----------

# MAGIC %md
# MAGIC ## How the references were resolved

# COMMAND ----------

display(spark.sql("""
WITH refs AS (
  SELECT 'order' AS reference, order_method AS method FROM IDENTIFIER(:catalog || '.' || :schema || '.doc_fields') WHERE order_method IS NOT NULL
  UNION ALL SELECT 'customer', cust_method FROM IDENTIFIER(:catalog || '.' || :schema || '.doc_fields') WHERE cust_method IS NOT NULL
  UNION ALL SELECT 'supplier', supp_method FROM IDENTIFIER(:catalog || '.' || :schema || '.doc_fields') WHERE supp_method IS NOT NULL
  UNION ALL SELECT 'named party', party_method FROM IDENTIFIER(:catalog || '.' || :schema || '.doc_fields') WHERE party_method IS NOT NULL
  UNION ALL SELECT 'order line', method FROM IDENTIFIER(:catalog || '.' || :schema || '.doc_lines'))
SELECT reference, method, count(*) AS n FROM refs GROUP BY reference, method ORDER BY reference, method""", args=A))

resolved = spark.sql("""
WITH refs AS (
  SELECT order_method AS method FROM IDENTIFIER(:catalog || '.' || :schema || '.doc_fields') WHERE order_method IS NOT NULL
  UNION ALL SELECT cust_method FROM IDENTIFIER(:catalog || '.' || :schema || '.doc_fields') WHERE cust_method IS NOT NULL
  UNION ALL SELECT supp_method FROM IDENTIFIER(:catalog || '.' || :schema || '.doc_fields') WHERE supp_method IS NOT NULL
  UNION ALL SELECT party_method FROM IDENTIFIER(:catalog || '.' || :schema || '.doc_fields') WHERE party_method IS NOT NULL
  UNION ALL SELECT method FROM IDENTIFIER(:catalog || '.' || :schema || '.doc_lines'))
SELECT count(*) AS named, count_if(method <> 'unresolved') AS resolved, round(100 * count_if(method <> 'unresolved') / count(*), 1) AS pct
FROM refs""", args=A).first()
print(f"{resolved['resolved']:,} of {resolved['named']:,} references resolved to a TPC-H key ({resolved['pct']}%)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check: the counts, the Hamburg strike traced to its nation, and (all documents) the kit's measured tables

# COMMAND ----------

n = {t: spark.table(f"{CATALOG}.{SCHEMA}.{t}").count() for t in ("parsed_text", "doc_fields", "doc_lines", "customer_ka", "supplier_n")}
print(n)
assert n["doc_fields"] == n["parsed_text"] and n["customer_ka"] == 15000000 and n["supplier_n"] == 1000000, n

strike = spark.sql("""
SELECT f.doc_id, f.title, f.event_type, f.port, f.event_start, f.event_end, f.event_nation_key, n.n_name AS nation
FROM IDENTIFIER(:catalog || '.' || :schema || '.doc_fields') f LEFT JOIN IDENTIFIER(:tpch || '.nation') n ON n.n_nationkey = f.event_nation_key
WHERE f.doc_id = 'news_item-010'""", args=A)
display(strike)
s = strike.first()
assert s is not None and s["nation"] == "GERMANY" and "hamburg" in (s["port"] or "").lower(), s

# With every document and the fields the kit measured (04 in mode = load), doc_fields and doc_lines must equal the
# kit's own tables. After 04 in mode = run the model's fields differ a little, and so may these.


def differ(t):
    """(rows built and not shipped, rows shipped and not built) of table t against data/<t>.parquet."""
    if os.path.exists(f"{DATA}/{t}.parquet"):
        shutil.copy(f"{DATA}/{t}.parquet", f"{STAGE}/{t}.parquet")
    built = spark.table(f"{CATALOG}.{SCHEMA}.{t}")
    shipped = spark.read.parquet(f"{STAGE}/{t}.parquet").select(built.columns)
    return built.exceptAll(shipped).count(), shipped.exceptAll(built).count()


if n["parsed_text"] == 3000:
    measured = all(differ(t) == (0, 0) for t in ("extracted", "extracted_a1"))
    for t in ("doc_fields", "doc_lines"):
        d = differ(t)
        print(t, "rows differing from the kit's measured table (built only, shipped only):", d)
        assert d == (0, 0) or not measured, f"{t} differs from the kit's measured {t} though its inputs are the same"
    print("the fields are the kit's measured ones:", measured)
print("Next, 06_measure (optional) or 07_graph")
