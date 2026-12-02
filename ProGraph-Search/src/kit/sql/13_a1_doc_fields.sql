-- Date patterns the default parser policy rejects instead of returning NULL:
SET LEGACY_TIME_PARSER_POLICY = CORRECTED;
-- Pattern A1 (databricks): documents become data ahead of time.
-- Input: {kit}.documents (type, title, file date), {kit}.extracted (the ai_extract fields) and
-- {kit}.extracted_a1 (the A1 fields), both (doc_id, type, field, value); the TPC-H tables; the kit's name views and
-- focus tables. Output: {kit}.doc_fields (one row per document, values normalised and resolved to TPC-H keys) and
-- {kit}.doc_lines (one row per order line a document names).

-- The customer and supplier tables with their names (from the kit's name views) for the mapping; a customer of the
-- focus set is a key account.
CREATE OR REPLACE TABLE {kit}.customer_ka AS
SELECT c.*, v.company_name, f.c_custkey IS NOT NULL AS key_account
FROM {tpch}.customer c JOIN {kit}.v_customer_names v ON v.c_custkey = c.c_custkey
LEFT JOIN {kit}.focus_customers f ON f.c_custkey = c.c_custkey;

CREATE OR REPLACE TABLE {kit}.supplier_n AS
SELECT s.*, v.company_name FROM {tpch}.supplier s JOIN {kit}.v_supplier_names v ON v.s_suppkey = s.s_suppkey;

-- Which extracted field gives which column, per document type (lowest prio wins).
CREATE OR REPLACE TABLE {kit}.a1_roles AS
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
) AS r(type, field, role, prio);

-- The extracted values by role, one row per (document, role, field); empty answers dropped.
CREATE OR REPLACE TABLE {kit}.a1_values AS
SELECT e.doc_id, e.type, r.role, r.prio, trim(e.value) AS value
FROM (SELECT doc_id, type, field, value FROM {kit}.extracted
      UNION ALL SELECT doc_id, type, field, value FROM {kit}.extracted_a1) e
JOIN {kit}.a1_roles r ON r.type = e.type AND r.field = e.field
WHERE e.value IS NOT NULL AND trim(e.value) <> '' AND lower(trim(e.value)) NOT IN ('null', 'none', 'n/a', 'not stated');

CREATE OR REPLACE TABLE {kit}.doc_fields AS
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
  FROM {kit}.documents d LEFT JOIN {kit}.a1_values f ON f.doc_id = d.doc_id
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
         coalesce(coalesce(CAST(try_to_timestamp(regexp_replace(r.doc_date, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'yyyy-MM-dd') AS DATE), CAST(try_to_timestamp(regexp_replace(r.doc_date, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'MMMM d, yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.doc_date, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'MMM. d, yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.doc_date, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'MMM d, yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.doc_date, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'M/d/yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.doc_date, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'd.M.yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.doc_date, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'd/M/yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.doc_date, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'yyyy/MM/dd') AS DATE), CAST(try_to_timestamp(regexp_replace(r.doc_date, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'd MMMM yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.doc_date, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'yyyyMMdd') AS DATE), CAST(try_to_timestamp(regexp_extract(r.doc_date, '([0-9]{1,2} [A-Za-z]{3} [0-9]{4})', 1), 'd MMM yyyy') AS DATE)), CAST(r.file_date AS DATE)) AS doc_date_n,
         CASE WHEN coalesce(CAST(try_to_timestamp(regexp_replace(r.doc_date, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'yyyy-MM-dd') AS DATE), CAST(try_to_timestamp(regexp_replace(r.doc_date, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'MMMM d, yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.doc_date, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'MMM. d, yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.doc_date, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'MMM d, yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.doc_date, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'M/d/yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.doc_date, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'd.M.yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.doc_date, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'd/M/yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.doc_date, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'yyyy/MM/dd') AS DATE), CAST(try_to_timestamp(regexp_replace(r.doc_date, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'd MMMM yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.doc_date, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'yyyyMMdd') AS DATE), CAST(try_to_timestamp(regexp_extract(r.doc_date, '([0-9]{1,2} [A-Za-z]{3} [0-9]{4})', 1), 'd MMM yyyy') AS DATE)) IS NOT NULL THEN 'extracted' ELSE 'file' END AS doc_date_from,
         coalesce(CAST(try_to_timestamp(regexp_replace(r.event_start, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'yyyy-MM-dd') AS DATE), CAST(try_to_timestamp(regexp_replace(r.event_start, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'MMMM d, yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.event_start, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'MMM. d, yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.event_start, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'MMM d, yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.event_start, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'M/d/yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.event_start, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'd.M.yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.event_start, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'd/M/yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.event_start, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'yyyy/MM/dd') AS DATE), CAST(try_to_timestamp(regexp_replace(r.event_start, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'd MMMM yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.event_start, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'yyyyMMdd') AS DATE), CAST(try_to_timestamp(regexp_extract(r.event_start, '([0-9]{1,2} [A-Za-z]{3} [0-9]{4})', 1), 'd MMM yyyy') AS DATE)) AS event_start_n,
         coalesce(CAST(try_to_timestamp(regexp_replace(r.event_end, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'yyyy-MM-dd') AS DATE), CAST(try_to_timestamp(regexp_replace(r.event_end, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'MMMM d, yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.event_end, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'MMM. d, yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.event_end, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'MMM d, yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.event_end, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'M/d/yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.event_end, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'd.M.yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.event_end, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'd/M/yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.event_end, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'yyyy/MM/dd') AS DATE), CAST(try_to_timestamp(regexp_replace(r.event_end, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'd MMMM yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.event_end, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'yyyyMMdd') AS DATE), CAST(try_to_timestamp(regexp_extract(r.event_end, '([0-9]{1,2} [A-Za-z]{3} [0-9]{4})', 1), 'd MMM yyyy') AS DATE)) AS event_end_n,
         coalesce(CAST(try_to_timestamp(regexp_replace(r.period_from, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'yyyy-MM-dd') AS DATE), CAST(try_to_timestamp(regexp_replace(r.period_from, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'MMMM d, yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.period_from, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'MMM. d, yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.period_from, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'MMM d, yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.period_from, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'M/d/yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.period_from, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'd.M.yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.period_from, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'd/M/yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.period_from, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'yyyy/MM/dd') AS DATE), CAST(try_to_timestamp(regexp_replace(r.period_from, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'd MMMM yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.period_from, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'yyyyMMdd') AS DATE), CAST(try_to_timestamp(regexp_extract(r.period_from, '([0-9]{1,2} [A-Za-z]{3} [0-9]{4})', 1), 'd MMM yyyy') AS DATE)) AS period_from_n,
         coalesce(CAST(try_to_timestamp(regexp_replace(r.period_to, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'yyyy-MM-dd') AS DATE), CAST(try_to_timestamp(regexp_replace(r.period_to, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'MMMM d, yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.period_to, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'MMM. d, yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.period_to, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'MMM d, yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.period_to, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'M/d/yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.period_to, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'd.M.yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.period_to, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'd/M/yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.period_to, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'yyyy/MM/dd') AS DATE), CAST(try_to_timestamp(regexp_replace(r.period_to, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'd MMMM yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.period_to, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'yyyyMMdd') AS DATE), CAST(try_to_timestamp(regexp_extract(r.period_to, '([0-9]{1,2} [A-Za-z]{3} [0-9]{4})', 1), 'd MMM yyyy') AS DATE)) AS period_to_n,
         coalesce(CAST(try_to_timestamp(regexp_replace(r.effective_date, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'yyyy-MM-dd') AS DATE), CAST(try_to_timestamp(regexp_replace(r.effective_date, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'MMMM d, yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.effective_date, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'MMM. d, yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.effective_date, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'MMM d, yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.effective_date, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'M/d/yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.effective_date, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'd.M.yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.effective_date, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'd/M/yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.effective_date, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'yyyy/MM/dd') AS DATE), CAST(try_to_timestamp(regexp_replace(r.effective_date, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'd MMMM yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.effective_date, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'yyyyMMdd') AS DATE), CAST(try_to_timestamp(regexp_extract(r.effective_date, '([0-9]{1,2} [A-Za-z]{3} [0-9]{4})', 1), 'd MMM yyyy') AS DATE)) AS effective_date_n,
         coalesce(CAST(try_to_timestamp(regexp_replace(r.deadline, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'yyyy-MM-dd') AS DATE), CAST(try_to_timestamp(regexp_replace(r.deadline, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'MMMM d, yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.deadline, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'MMM. d, yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.deadline, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'MMM d, yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.deadline, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'M/d/yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.deadline, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'd.M.yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.deadline, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'd/M/yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.deadline, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'yyyy/MM/dd') AS DATE), CAST(try_to_timestamp(regexp_replace(r.deadline, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'd MMMM yyyy') AS DATE), CAST(try_to_timestamp(regexp_replace(r.deadline, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'yyyyMMdd') AS DATE), CAST(try_to_timestamp(regexp_extract(r.deadline, '([0-9]{1,2} [A-Za-z]{3} [0-9]{4})', 1), 'd MMM yyyy') AS DATE)) AS deadline_n,
         nullif(upper(regexp_extract(lower(r.material), '(steel|copper|brass|tin|nickel)', 1)), '') AS material_n,
         CASE r.type WHEN 'recall_notice' THEN 'recall' WHEN 'trade_advisory' THEN 'import licence measure'
                     ELSE lower(trim(r.event_type)) END AS event_type_n,
         upper(trim(r.complaint_code)) AS complaint_code_n
  FROM r),
-- The account book (the kit's focus customers) and the vendor book (the suppliers of their order lines), by folded name.
acct_book AS (SELECT v.c_custkey, regexp_replace(lower(v.company_name), '[^a-z0-9]', '') AS nm
              FROM {kit}.v_customer_names v JOIN {kit}.focus_customers f ON f.c_custkey = v.c_custkey),
vend_book AS (SELECT v.s_suppkey, regexp_replace(lower(v.company_name), '[^a-z0-9]', '') AS nm, lower(v.city) AS city FROM {kit}.v_supplier_names v
              WHERE v.s_suppkey IN (SELECT l_suppkey FROM {kit}.focus_lineitems UNION SELECT s_suppkey FROM {kit}.focus_suppliers)),
-- Suppliers some document names by vendor number: the tiebreak when several in the vendor book share a name.
known_supp AS (SELECT DISTINCT s.s_suppkey FROM n JOIN {tpch}.supplier s ON s.s_suppkey = n.vendno_cand),
-- Orders: the printed number when it names an order; else a document that prints the same invoice, shipment or
-- customer PO number.
o1 AS (SELECT n.*, o.o_orderkey AS order_printed, o.o_custkey AS order_cust_printed
       FROM n LEFT JOIN {tpch}.orders o ON o.o_orderkey = n.order_cand),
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
o3 AS (SELECT o2.*, o.o_custkey AS order_cust FROM o2 LEFT JOIN {tpch}.orders o ON o.o_orderkey = o2.order_key),
-- Customers: the printed customer or account number; else the name in the account book (the order's customer first
-- when several share the name); else the order's customer.
cn AS (SELECT o3.doc_id, count(a.c_custkey) AS n_cand, max(CASE WHEN a.c_custkey = o3.order_cust THEN a.c_custkey END) AS by_order,
              min(a.c_custkey) AS one
       FROM o3 JOIN acct_book a ON a.nm = coalesce(o3.cust_name_n, o3.party_name_n) GROUP BY o3.doc_id),
c1 AS (SELECT o3.*, c.c_custkey AS cust_printed,
              CASE WHEN cn.by_order IS NOT NULL THEN cn.by_order WHEN cn.n_cand = 1 THEN cn.one END AS cust_by_name, cn.n_cand AS cust_name_candidates
       FROM o3 LEFT JOIN {tpch}.customer c ON c.c_custkey = o3.custno_cand LEFT JOIN cn ON cn.doc_id = o3.doc_id),
-- Suppliers: the printed vendor number; else the name in the vendor book, where several share it the one that
-- supplies a line of the document's order, else the one in the document's city, else the one another document
-- names by vendor number.
order_supp AS (SELECT DISTINCT c1.doc_id, l.l_suppkey FROM c1 JOIN {tpch}.lineitem l ON l.l_orderkey = c1.order_key),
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
       FROM c1 LEFT JOIN {tpch}.supplier s ON s.s_suppkey = c1.vendno_cand LEFT JOIN sn ON sn.doc_id = c1.doc_id),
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
LEFT JOIN {tpch}.nation nat ON nat.n_name = upper(trim(res.country))
LEFT JOIN {kit}.wl_brand b ON regexp_replace(lower(b.brand_name), '[^a-z0-9]', '') = regexp_replace(lower(res.brand), '[^a-z0-9]', '');

-- The order lines a document names: "order/line" pairs, or "line, item" pairs read against the document's order
-- (or, with no order, against its customer's orders).
CREATE OR REPLACE TABLE {kit}.doc_lines AS
WITH ol AS (
  SELECT doc_id, m FROM (SELECT f.doc_id, explode(regexp_extract_all(f.lines_ol, '[0-9]{5,}[ ]*/[ ]*[0-9]{1,2}', 0)) AS m
                         FROM (SELECT doc_id, min_by(value, prio) AS lines_ol FROM {kit}.a1_values WHERE role = 'lines_ol' GROUP BY doc_id) f) x),
li AS (
  SELECT doc_id, m FROM (SELECT f.doc_id, explode(regexp_extract_all(f.lines_li, '[0-9]{1,2}[^0-9]{1,30}?[0-9]{7,8}', 0)) AS m
                         FROM (SELECT doc_id, min_by(value, prio) AS lines_li FROM {kit}.a1_values WHERE role = 'lines_li' GROUP BY doc_id) f) x),
olk AS (SELECT ol.doc_id, ol.m, TRY_CAST(regexp_extract(ol.m, '([0-9]{5,})', 1) AS BIGINT) AS o,
               TRY_CAST(regexp_extract(ol.m, '/[ ]*([0-9]{1,2})', 1) AS BIGINT) AS ln FROM ol),
lik AS (SELECT li.doc_id, li.m, TRY_CAST(regexp_extract(li.m, '^([0-9]{1,2})', 1) AS BIGINT) AS ln,
               TRY_CAST(regexp_extract(li.m, '([0-9]{7,8})$', 1) AS BIGINT) AS item, df.order_key, df.cust_key
        FROM li JOIN {kit}.doc_fields df ON df.doc_id = li.doc_id),
lik_by_order AS (SELECT lik.doc_id, lik.m, l.l_orderkey, l.l_linenumber
                 FROM lik JOIN {tpch}.lineitem l ON l.l_orderkey = lik.order_key AND l.l_linenumber = lik.ln AND l.l_partkey = lik.item),
lik_by_cust AS (SELECT lik.doc_id, lik.m, l.l_orderkey, l.l_linenumber
                FROM lik JOIN {tpch}.lineitem l ON l.l_linenumber = lik.ln AND l.l_partkey = lik.item
                JOIN {tpch}.orders o ON o.o_orderkey = l.l_orderkey AND o.o_custkey = lik.cust_key
                WHERE lik.order_key IS NULL),
lik_res AS (SELECT * FROM lik_by_order UNION ALL SELECT * FROM lik_by_cust)
SELECT olk.doc_id, olk.m AS printed_as, l.l_orderkey, l.l_linenumber, l.l_orderkey IS NOT NULL AS resolved,
       CASE WHEN l.l_orderkey IS NOT NULL THEN 'printed key' ELSE 'unresolved' END AS method
FROM olk LEFT JOIN {tpch}.lineitem l ON l.l_orderkey = olk.o AND l.l_linenumber = olk.ln
UNION ALL
SELECT lik.doc_id, lik.m, r.l_orderkey, r.l_linenumber, r.l_orderkey IS NOT NULL,
       CASE WHEN r.l_orderkey IS NOT NULL THEN 'printed key' ELSE 'unresolved' END
FROM lik LEFT JOIN lik_res r ON r.doc_id = lik.doc_id AND r.m = lik.m;
