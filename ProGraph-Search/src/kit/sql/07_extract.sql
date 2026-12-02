-- Step 2b: ai_extract per document type, one row per (document, field).
CREATE OR REPLACE TABLE {kit}.extracted AS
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
  FROM {kit}.parsed_text p JOIN {kit}.documents d USING (doc_id))
SELECT doc_id, type, kv.key AS field, kv.value AS value
FROM x LATERAL VIEW explode(from_json(j, 'map<string,string>')) kv AS key, value;
