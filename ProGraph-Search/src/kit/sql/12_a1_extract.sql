-- Pattern A1, step 1 (Databricks): the A1 fields with ai_extract over the parsed text, one row per (document, field).
-- Same shape as {kit}.extracted (07_extract.sql), which A1 reads as it is.
CREATE OR REPLACE TABLE {kit}.extracted_a1 AS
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
  FROM {kit}.parsed_text p JOIN {kit}.documents d USING (doc_id)
  WHERE d.type IN ('order_ack', 'invoice', 'credit_memo', 'return_authorisation', 'customer_statement', 'demand_letter', 'dunning_letter', 'call_log', 'account_notes', 'complaint_email', 'breach_notice', 'arbitration_summary', 'news_item', 'recall_notice', 'trade_advisory', 'bill_of_lading', 'insurance_claim', 'packing_list', 'edi_856', 'edi_810', 'goods_receipt_note', 'price_agreement', 'replenishment_po', 'supplier_quote'))
SELECT doc_id, type, kv.key AS field, kv.value AS value
FROM x LATERAL VIEW explode(from_json(j, 'map<string,string>')) kv AS key, value;
