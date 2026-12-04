# Databricks notebook source
# MAGIC %md
# MAGIC # 06 Measure (optional): the trial's figures
# MAGIC
# MAGIC **What it does.** Scores each step against what the documents were generated from:
# MAGIC 1. TPC-H is the standard SF100 (a hash of every row of the eight tables);
# MAGIC 2. every TPC-H fact the documents state is true of the tables;
# MAGIC 3. the fields read by `ai_extract` (notebook 04) against the values each document prints: about 96% correct;
# MAGIC 4. the references resolved to TPC-H keys (notebook 05): about 94% resolved, and nearly all of them right;
# MAGIC 5. only if the `triples` widget asks: free triples written by a model (`ai_query`), scored against the facts.
# MAGIC
# MAGIC **Reads.** `ground_truth`, `extraction_gold`, `documents`, `parsed_text`, `extracted`, `doc_fields`, `doc_lines`
# MAGIC and TPC-H.
# MAGIC
# MAGIC **Writes.** Nothing, unless `triples` is `load` or `run`: then `triples_raw` (the model's answer per document) and
# MAGIC `triples_extracted` (its triples).
# MAGIC
# MAGIC **The `triples` widget.** `skip` (the default) leaves the triples out. `load` loads the kit's measured triples, no
# MAGIC model call. `run` asks the chat model named by `chat_endpoint` to write each document's triples, with the kit's
# MAGIC prompt (`src/kit/a2/triple_prompt.txt`), for the documents `sample` selects of those with text.
# MAGIC
# MAGIC **Costs.** No model calls unless `triples = run`: then one `ai_query` per document (3,000 for all, with a prompt
# MAGIC of about 12,000 tokens each, the costliest step of the kit; `sample = 10` is about 290). The TPC-H hash reads
# MAGIC every row of SF100: a few minutes.

# COMMAND ----------

dbutils.widgets.text("catalog", "main", "catalog")
dbutils.widgets.text("schema", "prograph_search", "schema")
dbutils.widgets.text("volume", "kit", "volume")
dbutils.widgets.text("tpch", "samples.tpch_sf100", "TPC-H SF100 schema")
dbutils.widgets.text("warehouse_id", "", "serverless SQL warehouse id")
dbutils.widgets.dropdown("triples", "skip", ["skip", "load", "run"], "free triples: skip, load or run")
dbutils.widgets.text("sample", "all", "sample (triples = run): all, or N documents per type")
dbutils.widgets.text("chat_endpoint", "databricks-claude-sonnet-4-5", "chat model (triples = run)")

CATALOG, SCHEMA, VOLUME = (dbutils.widgets.get(w) for w in ("catalog", "schema", "volume"))
TRIPLES, SAMPLE = dbutils.widgets.get("triples"), dbutils.widgets.get("sample").strip().lower()
assert TRIPLES in ("skip", "load", "run"), f"triples is skip, load or run, not {TRIPLES!r}"
assert SAMPLE == "all" or (SAMPLE.isdigit() and int(SAMPLE) > 0), f"sample is all or a positive number, not {SAMPLE!r}"
A = {"catalog": CATALOG, "schema": SCHEMA, "tpch": dbutils.widgets.get("tpch")}
FIGURES = {}

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. TPC-H is the standard SF100
# MAGIC
# MAGIC Each table's row count and the sum of a hash of every row, against the values of the published SF100.

# COMMAND ----------

tpch = spark.sql(r"""
WITH got AS (
SELECT 'region' AS table_name, count(*) AS row_count, CAST(sum(CAST(xxhash64(CAST(r_regionkey AS BIGINT)) AS DECIMAL(38,0))) AS DECIMAL(38,0)) AS hash_sum FROM IDENTIFIER(:tpch || '.region')
UNION ALL
SELECT 'nation' AS table_name, count(*) AS row_count, CAST(sum(CAST(xxhash64(CAST(n_nationkey AS BIGINT), CAST(n_regionkey AS BIGINT)) AS DECIMAL(38,0))) AS DECIMAL(38,0)) AS hash_sum FROM IDENTIFIER(:tpch || '.nation')
UNION ALL
SELECT 'supplier' AS table_name, count(*) AS row_count, CAST(sum(CAST(xxhash64(CAST(s_suppkey AS BIGINT), CAST(s_nationkey AS BIGINT), CAST(round(s_acctbal * 100) AS BIGINT)) AS DECIMAL(38,0))) AS DECIMAL(38,0)) AS hash_sum FROM IDENTIFIER(:tpch || '.supplier')
UNION ALL
SELECT 'customer' AS table_name, count(*) AS row_count, CAST(sum(CAST(xxhash64(CAST(c_custkey AS BIGINT), CAST(c_nationkey AS BIGINT), CAST(round(c_acctbal * 100) AS BIGINT)) AS DECIMAL(38,0))) AS DECIMAL(38,0)) AS hash_sum FROM IDENTIFIER(:tpch || '.customer')
UNION ALL
SELECT 'part' AS table_name, count(*) AS row_count, CAST(sum(CAST(xxhash64(CAST(p_partkey AS BIGINT), CAST(p_size AS BIGINT), CAST(round(p_retailprice * 100) AS BIGINT)) AS DECIMAL(38,0))) AS DECIMAL(38,0)) AS hash_sum FROM IDENTIFIER(:tpch || '.part')
UNION ALL
SELECT 'partsupp' AS table_name, count(*) AS row_count, CAST(sum(CAST(xxhash64(CAST(ps_partkey AS BIGINT), CAST(ps_suppkey AS BIGINT), CAST(ps_availqty AS BIGINT), CAST(round(ps_supplycost * 100) AS BIGINT)) AS DECIMAL(38,0))) AS DECIMAL(38,0)) AS hash_sum FROM IDENTIFIER(:tpch || '.partsupp')
UNION ALL
SELECT 'orders' AS table_name, count(*) AS row_count, CAST(sum(CAST(xxhash64(CAST(o_orderkey AS BIGINT), CAST(o_custkey AS BIGINT), CAST(round(o_totalprice * 100) AS BIGINT), CAST(datediff(o_orderdate, DATE '1970-01-01') AS BIGINT)) AS DECIMAL(38,0))) AS DECIMAL(38,0)) AS hash_sum FROM IDENTIFIER(:tpch || '.orders')
UNION ALL
SELECT 'lineitem' AS table_name, count(*) AS row_count, CAST(sum(CAST(xxhash64(CAST(l_orderkey AS BIGINT), CAST(l_linenumber AS BIGINT), CAST(l_partkey AS BIGINT), CAST(l_suppkey AS BIGINT), CAST(round(l_quantity * 100) AS BIGINT), CAST(round(l_extendedprice * 100) AS BIGINT), CAST(round(l_discount * 100) AS BIGINT), CAST(datediff(l_shipdate, DATE '1970-01-01') AS BIGINT), CAST(datediff(l_receiptdate, DATE '1970-01-01') AS BIGINT)) AS DECIMAL(38,0))) AS DECIMAL(38,0)) AS hash_sum FROM IDENTIFIER(:tpch || '.lineitem')

), expected (table_name, row_count, hash_sum) AS (VALUES
  ('customer', CAST(15000000 AS BIGINT), CAST('3602533371103406336902' AS DECIMAL(38,0))),
  ('lineitem', CAST(600037902 AS BIGINT), CAST('-179549416792424644036657' AS DECIMAL(38,0))),
  ('nation', CAST(25 AS BIGINT), CAST('-78255226521009464302' AS DECIMAL(38,0))),
  ('orders', CAST(150000000 AS BIGINT), CAST('-52916726037809301477313' AS DECIMAL(38,0))),
  ('part', CAST(20000000 AS BIGINT), CAST('7624925755610617594283' AS DECIMAL(38,0))),
  ('partsupp', CAST(80000000 AS BIGINT), CAST('-18547872856527434475586' AS DECIMAL(38,0))),
  ('region', CAST(5 AS BIGINT), CAST('-12002864373251589671' AS DECIMAL(38,0))),
  ('supplier', CAST(1000000 AS BIGINT), CAST('1890552607869578991156' AS DECIMAL(38,0))))
SELECT e.table_name, g.row_count, e.row_count AS expected_rows, g.hash_sum, e.hash_sum AS expected_hash,
       coalesce(g.row_count = e.row_count AND g.hash_sum = e.hash_sum, false) AS ok
FROM expected e LEFT JOIN got g ON g.table_name = e.table_name
ORDER BY e.table_name""", args=A).toPandas()
display(tpch[["table_name", "row_count", "expected_rows", "ok"]])
FIGURES["TPC-H tables matching SF100"] = f"{int(tpch.ok.sum())} of {len(tpch)}"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Every TPC-H fact the documents state, checked against the tables
# MAGIC
# MAGIC One row per kind of fact, then ALL. A fact of a kind no check covers counts as a mismatch, so nothing passes
# MAGIC unchecked.

# COMMAND ----------

facts = spark.sql(r"""
WITH gt AS (SELECT doc_id, subject, predicate, object, kind FROM IDENTIFIER(:catalog || '.' || :schema || '.ground_truth')),
r AS (SELECT * FROM gt WHERE kind = 'restated'),
-- the call-notes aggregates are over the twelve months to the call date recorded in the same document
call_dates AS (SELECT DISTINCT r.doc_id, TRY_CAST(split_part(r.subject, '/', 2) AS BIGINT) AS ck, CAST(g.object AS DATE) AS d
         FROM r JOIN gt g ON g.doc_id = r.doc_id AND g.predicate = 'discussedOn'
         WHERE r.predicate IN ('ordersLast12Months', 'orderValueLast12Months', 'lateLinesLast12Months')),
ao AS (SELECT a.doc_id, a.ck, o.o_orderkey, o.o_totalprice FROM call_dates a JOIN IDENTIFIER(:tpch || '.orders') o ON o.o_custkey = a.ck AND o.o_orderdate > date_add(a.d, -365) AND o.o_orderdate <= a.d),
ag AS (SELECT x.doc_id, x.ck, CAST(x.n_orders AS STRING) AS n_orders, CAST(CAST(x.value AS DECIMAL(18,2)) AS STRING) AS value, CAST(coalesce(y.late, 0) AS STRING) AS late
       FROM (SELECT doc_id, ck, count(*) AS n_orders, sum(o_totalprice) AS value FROM ao GROUP BY doc_id, ck) x
       LEFT JOIN (SELECT ao.doc_id, ao.ck, count(*) AS late FROM ao JOIN IDENTIFIER(:tpch || '.lineitem') l ON l.l_orderkey = ao.o_orderkey
                  WHERE l.l_receiptdate > l.l_commitdate GROUP BY ao.doc_id, ao.ck) y ON y.doc_id = x.doc_id AND y.ck = x.ck),
refs AS (SELECT DISTINCT ref, split_part(ref, '/', 1) AS cls FROM (
          SELECT subject AS ref FROM gt WHERE kind = 'new' UNION ALL SELECT object FROM gt WHERE kind = 'new') u
        WHERE split_part(ref, '/', 1) IN ('Customer', 'Supplier', 'Part', 'PartSupplier', 'LineItem', 'Order', 'Nation')),
checks AS (
  SELECT 'LineItem.' || r.predicate AS family, r.subject, r.object AS expected, CASE r.predicate WHEN 'commitDate' THEN CAST(l.l_commitdate AS STRING) WHEN 'discount' THEN CAST(CAST(l.l_discount AS DECIMAL(18,2)) AS STRING) WHEN 'extendedPrice' THEN CAST(CAST(l.l_extendedprice AS DECIMAL(18,2)) AS STRING) WHEN 'lineOf' THEN 'Order/' || CAST(l.l_orderkey AS STRING) WHEN 'ofPart' THEN 'Part/' || CAST(l.l_partkey AS STRING) WHEN 'quantity' THEN CAST(CAST(l.l_quantity AS BIGINT) AS STRING) WHEN 'receiptDate' THEN CAST(l.l_receiptdate AS STRING) WHEN 'returnFlag' THEN l.l_returnflag WHEN 'shipDate' THEN CAST(l.l_shipdate AS STRING) WHEN 'shipInstruct' THEN l.l_shipinstruct WHEN 'shipMode' THEN l.l_shipmode WHEN 'suppliedBy' THEN 'Supplier/' || CAST(l.l_suppkey AS STRING) WHEN 'tax' THEN CAST(CAST(l.l_tax AS DECIMAL(18,2)) AS STRING) END AS actual
  FROM r LEFT JOIN IDENTIFIER(:tpch || '.lineitem') l ON l.l_orderkey = TRY_CAST(split_part(split_part(r.subject, '/', 2), '-', 1) AS BIGINT) AND l.l_linenumber = TRY_CAST(split_part(split_part(r.subject, '/', 2), '-', 2) AS BIGINT)
  WHERE r.subject LIKE 'LineItem/%'
  UNION ALL
  SELECT 'Order.' || r.predicate, r.subject, r.object, CASE r.predicate WHEN 'clerk' THEN o.o_clerk WHEN 'orderDate' THEN CAST(o.o_orderdate AS STRING) WHEN 'orderPriority' THEN o.o_orderpriority WHEN 'placedBy' THEN 'Customer/' || CAST(o.o_custkey AS STRING) WHEN 'totalPrice' THEN CAST(CAST(o.o_totalprice AS DECIMAL(18,2)) AS STRING) END
  FROM r LEFT JOIN IDENTIFIER(:tpch || '.orders') o ON o.o_orderkey = TRY_CAST(split_part(r.subject, '/', 2) AS BIGINT) WHERE r.subject LIKE 'Order/%'
  UNION ALL
  SELECT 'Part.' || r.predicate, r.subject, r.object, CASE r.predicate WHEN 'brand' THEN p.p_brand WHEN 'container' THEN p.p_container WHEN 'manufacturer' THEN p.p_mfgr WHEN 'name' THEN v.product_name WHEN 'partType' THEN p.p_type WHEN 'retailPrice' THEN CAST(CAST(p.p_retailprice AS DECIMAL(18,2)) AS STRING) WHEN 'size' THEN CAST(CAST(p.p_size AS BIGINT) AS STRING) END
  FROM r LEFT JOIN IDENTIFIER(:tpch || '.part') p ON p.p_partkey = TRY_CAST(split_part(r.subject, '/', 2) AS BIGINT) LEFT JOIN IDENTIFIER(:catalog || '.' || :schema || '.v_part_names') v ON v.p_partkey = p.p_partkey
  WHERE r.subject LIKE 'Part/%'
  UNION ALL
  SELECT 'PartSupplier.' || r.predicate, r.subject, r.object, CASE r.predicate WHEN 'availableQty' THEN CAST(CAST(ps.ps_availqty AS BIGINT) AS STRING) WHEN 'ofPart' THEN 'Part/' || CAST(ps.ps_partkey AS STRING) WHEN 'suppliedBy' THEN 'Supplier/' || CAST(ps.ps_suppkey AS STRING) WHEN 'supplyCost' THEN CAST(CAST(ps.ps_supplycost AS DECIMAL(18,2)) AS STRING) END
  FROM r LEFT JOIN IDENTIFIER(:tpch || '.partsupp') ps ON ps.ps_partkey = TRY_CAST(split_part(split_part(r.subject, '/', 2), '-', 1) AS BIGINT) AND ps.ps_suppkey = TRY_CAST(split_part(split_part(r.subject, '/', 2), '-', 2) AS BIGINT)
  WHERE r.subject LIKE 'PartSupplier/%'
  UNION ALL
  SELECT 'Customer.' || r.predicate, r.subject, r.object, CASE r.predicate WHEN 'name' THEN v.company_name WHEN 'inNation' THEN 'Nation/' || CAST(c.c_nationkey AS STRING) WHEN 'hasContact' THEN 'Person/' || v.contact_name WHEN 'ordersLast12Months' THEN ag.n_orders WHEN 'orderValueLast12Months' THEN ag.value WHEN 'lateLinesLast12Months' THEN ag.late END
  FROM r LEFT JOIN IDENTIFIER(:tpch || '.customer') c ON c.c_custkey = TRY_CAST(split_part(r.subject, '/', 2) AS BIGINT) LEFT JOIN IDENTIFIER(:catalog || '.' || :schema || '.v_customer_names') v ON v.c_custkey = c.c_custkey
  LEFT JOIN ag ON ag.doc_id = r.doc_id AND ag.ck = c.c_custkey
  WHERE r.subject LIKE 'Customer/%'
  UNION ALL
  SELECT 'Supplier.' || r.predicate, r.subject, r.object, CASE r.predicate WHEN 'name' THEN v.company_name WHEN 'inNation' THEN 'Nation/' || CAST(s.s_nationkey AS STRING) END
  FROM r LEFT JOIN IDENTIFIER(:tpch || '.supplier') s ON s.s_suppkey = TRY_CAST(split_part(r.subject, '/', 2) AS BIGINT) LEFT JOIN IDENTIFIER(:catalog || '.' || :schema || '.v_supplier_names') v ON v.s_suppkey = s.s_suppkey
  WHERE r.subject LIKE 'Supplier/%'
  UNION ALL
  SELECT 'Nation.' || r.predicate, r.subject, r.object, CASE r.predicate WHEN 'inRegion' THEN 'Region/' || CAST(n.n_regionkey AS STRING) END
  FROM r LEFT JOIN IDENTIFIER(:tpch || '.nation') n ON n.n_nationkey = TRY_CAST(split_part(r.subject, '/', 2) AS BIGINT) WHERE r.subject LIKE 'Nation/%'
  UNION ALL
  SELECT 'Clerk.' || r.predicate, r.subject, r.object, CASE r.predicate WHEN 'name' THEN v.clerk_name END
  FROM r LEFT JOIN IDENTIFIER(:catalog || '.' || :schema || '.v_clerk_names') v ON v.o_clerk = split_part(r.subject, '/', 2) WHERE r.subject LIKE 'Clerk/%'
  UNION ALL
  -- a restated triple of a class no check above covers fails here, so nothing passes unchecked
  SELECT 'UNCHECKED.' || split_part(r.subject, '/', 1) || '.' || r.predicate, r.subject, r.object, CAST(NULL AS STRING)
  FROM r WHERE split_part(r.subject, '/', 1) NOT IN ('LineItem', 'Order', 'Part', 'PartSupplier', 'Customer', 'Supplier', 'Nation', 'Clerk')
  UNION ALL
  -- new triples: every TPC-H key they name must exist
  SELECT 'ref:' || x.cls, x.ref, 'exists',
         CASE WHEN coalesce(tc.c_custkey, ts.s_suppkey, tp.p_partkey, tor.o_orderkey, tn.n_nationkey, tps.ps_partkey, tl.l_orderkey) IS NOT NULL
              THEN 'exists' ELSE 'missing' END
  FROM refs x
  LEFT JOIN IDENTIFIER(:tpch || '.customer') tc ON x.cls = 'Customer' AND tc.c_custkey = TRY_CAST(split_part(x.ref, '/', 2) AS BIGINT)
  LEFT JOIN IDENTIFIER(:tpch || '.supplier') ts ON x.cls = 'Supplier' AND ts.s_suppkey = TRY_CAST(split_part(x.ref, '/', 2) AS BIGINT)
  LEFT JOIN IDENTIFIER(:tpch || '.part') tp ON x.cls = 'Part' AND tp.p_partkey = TRY_CAST(split_part(x.ref, '/', 2) AS BIGINT)
  LEFT JOIN IDENTIFIER(:tpch || '.orders') tor ON x.cls = 'Order' AND tor.o_orderkey = TRY_CAST(split_part(x.ref, '/', 2) AS BIGINT)
  LEFT JOIN IDENTIFIER(:tpch || '.nation') tn ON x.cls = 'Nation' AND tn.n_nationkey = TRY_CAST(split_part(x.ref, '/', 2) AS BIGINT)
  LEFT JOIN IDENTIFIER(:tpch || '.partsupp') tps ON x.cls = 'PartSupplier' AND tps.ps_partkey = TRY_CAST(split_part(split_part(x.ref, '/', 2), '-', 1) AS BIGINT) AND tps.ps_suppkey = TRY_CAST(split_part(split_part(x.ref, '/', 2), '-', 2) AS BIGINT)
  LEFT JOIN IDENTIFIER(:tpch || '.lineitem') tl ON x.cls = 'LineItem' AND tl.l_orderkey = TRY_CAST(split_part(split_part(x.ref, '/', 2), '-', 1) AS BIGINT) AND tl.l_linenumber = TRY_CAST(split_part(split_part(x.ref, '/', 2), '-', 2) AS BIGINT)
),
scored AS (SELECT family, subject, expected, actual, coalesce(actual = expected, false) AS ok FROM checks)
SELECT family, total, matched, mismatched, examples FROM (
  SELECT 0 AS o, family, count(*) AS total, count(*) FILTER (WHERE ok) AS matched, count(*) FILTER (WHERE NOT ok) AS mismatched,
         array_join(slice(collect_list(subject || ' expected=' || coalesce(expected, 'NULL') || ' actual=' || coalesce(actual, 'NULL')) FILTER (WHERE NOT ok), 1, 5), ' | ') AS examples
  FROM scored GROUP BY family
  UNION ALL
  SELECT 1, 'ALL', count(*), count(*) FILTER (WHERE ok), count(*) FILTER (WHERE NOT ok), array_join(slice(collect_list(subject || ' expected=' || coalesce(expected, 'NULL') || ' actual=' || coalesce(actual, 'NULL')) FILTER (WHERE NOT ok), 1, 5), ' | ') FROM scored) t
ORDER BY o, family""", args=A).toPandas()
display(facts)
row = facts[facts.family == "ALL"].iloc[0]
FIGURES["TPC-H facts the documents state"] = f"{int(row.total):,} checked, {int(row.mismatched)} mismatched"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. The fields: `ai_extract` against the values each document prints
# MAGIC
# MAGIC A field is predicted when a non-empty value came back, and correct when it equals the printed value after
# MAGIC normalisation (ids: letters and digits, upper case; dates: any of the forms the documents print, to ISO; amounts:
# MAGIC 2 decimals; names: case-folded letters and digits). Precision is correct over predicted, recall correct over the
# MAGIC printed fields. Only the documents with text (notebook 02) are scored.

# COMMAND ----------

spark.sql("SET LEGACY_TIME_PARSER_POLICY = CORRECTED")
spark.sql(r"""
CREATE OR REPLACE TEMPORARY FUNCTION date_strings(s STRING) RETURNS ARRAY<STRING> RETURN array(
  CAST(CAST(try_to_timestamp(regexp_replace(s, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'yyyy-MM-dd') AS DATE) AS STRING),
  CAST(CAST(try_to_timestamp(regexp_replace(s, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'MMMM d, yyyy') AS DATE) AS STRING),
  CAST(CAST(try_to_timestamp(regexp_replace(s, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'MMM. d, yyyy') AS DATE) AS STRING),
  CAST(CAST(try_to_timestamp(regexp_replace(s, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'MMM d, yyyy') AS DATE) AS STRING),
  CAST(CAST(try_to_timestamp(regexp_replace(s, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'M/d/yyyy') AS DATE) AS STRING),
  CAST(CAST(try_to_timestamp(regexp_replace(s, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'd.M.yyyy') AS DATE) AS STRING),
  CAST(CAST(try_to_timestamp(regexp_replace(s, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'd/M/yyyy') AS DATE) AS STRING),
  CAST(CAST(try_to_timestamp(regexp_replace(s, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'yyyy/MM/dd') AS DATE) AS STRING),
  CAST(CAST(try_to_timestamp(regexp_replace(s, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'd MMMM yyyy') AS DATE) AS STRING),
  CAST(CAST(try_to_timestamp(regexp_replace(s, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'yyyyMMdd') AS DATE) AS STRING),
  CAST(CAST(try_to_timestamp(regexp_extract(s, '([0-9]{1,2} [A-Za-z]{3} [0-9]{4})', 1), 'd MMM yyyy') AS DATE) AS STRING))""")

fields = spark.sql(r"""
WITH j AS (
  SELECT g.doc_id, g.type, g.format, g.scanned, g.field, g.kind, g.gold, e.value,
         e.value IS NOT NULL AND trim(e.value) <> '' AND lower(trim(e.value)) NOT IN ('null', 'none', 'n/a') AS predicted,
         coalesce(CASE g.kind
      WHEN 'id' THEN upper(regexp_replace(trim(e.value), '[^A-Za-z0-9]', '')) = g.gold
      WHEN 'digits' THEN regexp_replace(regexp_extract(trim(e.value), '([0-9]{5,})', 1), '^0+', '') = g.gold
      WHEN 'int' THEN CAST(TRY_CAST(regexp_replace(trim(e.value), '[^0-9]', '') AS BIGINT) AS STRING) = g.gold
      WHEN 'amount' THEN CAST(TRY_CAST(regexp_replace(trim(e.value), '[^0-9.]', '') AS DECIMAL(18,2)) AS STRING) = g.gold
                      OR (g.format = 'edi x12' AND CAST(CAST(TRY_CAST(regexp_replace(trim(e.value), '[^0-9]', '') AS DECIMAL(20,0)) / 100 AS DECIMAL(18,2)) AS STRING) = g.gold)
      WHEN 'name' THEN regexp_replace(lower(trim(e.value)), '[^a-z0-9]', '') = g.gold
                    OR (length(regexp_replace(lower(trim(e.value)), '[^a-z0-9]', '')) >= 0.6 * length(g.gold) AND g.gold LIKE regexp_replace(lower(trim(e.value)), '[^a-z0-9]', '') || '%')
      WHEN 'date' THEN array_contains(date_strings(trim(e.value)), g.gold)
    END, false) AS correct
  FROM IDENTIFIER(:catalog || '.' || :schema || '.extraction_gold') g LEFT JOIN IDENTIFIER(:catalog || '.' || :schema || '.extracted') e ON e.doc_id = g.doc_id AND e.field = g.field
  WHERE g.doc_id IN (SELECT doc_id FROM IDENTIFIER(:catalog || '.' || :schema || '.parsed_text'))),
k AS (SELECT *, predicted AND correct AS tp FROM j),
dims AS (
  SELECT 'type' AS dim, type AS val, * FROM k
  UNION ALL SELECT 'format', format, * FROM k
  UNION ALL SELECT 'subset', CASE WHEN scanned THEN 'scanned' ELSE 'not scanned' END, * FROM k
  UNION ALL SELECT 'all', 'all', * FROM k)
SELECT dim, val, count(*) AS gold_fields, count(*) FILTER (WHERE predicted) AS predicted, count(*) FILTER (WHERE tp) AS correct,
       round(count(*) FILTER (WHERE tp) / greatest(count(*) FILTER (WHERE predicted), 1), 3) AS prec,
       round(count(*) FILTER (WHERE tp) / count(*), 3) AS recall,
       array_join(slice(collect_list(doc_id || ':' || field || ' gold=' || gold || ' got=' || coalesce(value, 'NULL')) FILTER (WHERE NOT tp), 1, 10), ' | ') AS misses
FROM dims GROUP BY dim, val ORDER BY dim, val""", args=A).toPandas()
display(fields[fields.dim != "type"][["dim", "val", "gold_fields", "predicted", "correct", "prec", "recall"]])
display(fields[fields.dim == "type"][["val", "gold_fields", "correct", "prec", "recall", "misses"]])
a = fields[fields.dim == "all"].iloc[0]
FIGURES["fields, precision / recall"] = f"{a.prec} / {a.recall} of {int(a.gold_fields):,}"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. The references resolved to TPC-H keys
# MAGIC
# MAGIC How many references resolved, and whether each resolved key is one the document was written about.

# COMMAND ----------

res = spark.sql("""
WITH refs AS (
  SELECT 'order' AS reference, order_method AS method FROM IDENTIFIER(:catalog || '.' || :schema || '.doc_fields') WHERE order_method IS NOT NULL
  UNION ALL SELECT 'customer', cust_method FROM IDENTIFIER(:catalog || '.' || :schema || '.doc_fields') WHERE cust_method IS NOT NULL
  UNION ALL SELECT 'supplier', supp_method FROM IDENTIFIER(:catalog || '.' || :schema || '.doc_fields') WHERE supp_method IS NOT NULL
  UNION ALL SELECT 'named party', party_method FROM IDENTIFIER(:catalog || '.' || :schema || '.doc_fields') WHERE party_method IS NOT NULL
  UNION ALL SELECT 'order line', CASE WHEN resolved THEN 'printed key' ELSE 'unresolved' END FROM IDENTIFIER(:catalog || '.' || :schema || '.doc_lines'))
SELECT coalesce(reference, 'all') AS reference, count(*) AS named, count_if(method <> 'unresolved') AS resolved,
       round(100 * count_if(method <> 'unresolved') / count(*), 1) AS pct
FROM refs GROUP BY ROLLUP (reference) ORDER BY reference IS NULL, reference""", args=A).toPandas()
display(res)

right = spark.sql("""
WITH e AS (SELECT doc_id, explode(entities) AS ent FROM IDENTIFIER(:catalog || '.' || :schema || '.documents')),
k AS (SELECT doc_id, 'customer:' || cust_key AS ent FROM IDENTIFIER(:catalog || '.' || :schema || '.doc_fields') WHERE cust_key IS NOT NULL
      UNION ALL SELECT doc_id, 'supplier:' || supp_key FROM IDENTIFIER(:catalog || '.' || :schema || '.doc_fields') WHERE supp_key IS NOT NULL
      UNION ALL SELECT doc_id, 'order:' || order_key FROM IDENTIFIER(:catalog || '.' || :schema || '.doc_fields') WHERE order_key IS NOT NULL
      UNION ALL SELECT doc_id, 'lineitem:' || l_orderkey || '-' || l_linenumber FROM IDENTIFIER(:catalog || '.' || :schema || '.doc_lines') WHERE resolved)
SELECT count(*) AS resolved_keys, count(e.ent) AS correct,
       array_join(collect_list(k.doc_id || ' ' || k.ent) FILTER (WHERE e.ent IS NULL), ', ') AS wrong
FROM k LEFT JOIN e ON e.doc_id = k.doc_id AND e.ent = k.ent""", args=A).toPandas()
display(right)
allrow = res[res.reference == "all"].iloc[0]
FIGURES["references resolved to TPC-H keys"] = f"{allrow.pct}% of {int(allrow.named):,}"
FIGURES["resolved keys correct"] = f"{int(right.correct[0]):,} of {int(right.resolved_keys[0]):,}"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Free triples (only if asked): suggestions, not facts
# MAGIC
# MAGIC A chat model asked to write each document's facts as subject, predicate, object. Strict: subject, predicate and
# MAGIC object all equal after normalisation; relaxed: the subject's class, the predicate and the object equal (a
# MAGIC document's own identifier is not printed, so only its class can be matched). An extracted triple that names an
# MAGIC invented company or person as the documents name it counts as correct.

# COMMAND ----------

import os, shutil

if TRIPLES == "load":
    DATA, STAGE = os.path.abspath("../data"), f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/data"
    os.makedirs(STAGE, exist_ok=True)
    for name in ("triples_raw", "triples_extracted"):
        if os.path.exists(f"{DATA}/{name}.parquet"):
            shutil.copy(f"{DATA}/{name}.parquet", f"{STAGE}/{name}.parquet")
        (spark.read.parquet(f"{STAGE}/{name}.parquet").join(spark.table(f"{CATALOG}.{SCHEMA}.parsed_text").select("doc_id"),
                                                             "doc_id", "left_semi")
         .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.{SCHEMA}.{name}"))

if TRIPLES == "run":
    prompt = open(os.path.abspath("../src/kit/a2/triple_prompt.txt")).read()
    spark.sql("""
    CREATE OR REPLACE TEMPORARY VIEW selected AS
    SELECT d.doc_id FROM IDENTIFIER(:catalog || '.' || :schema || '.documents') d
    WHERE d.doc_id IN (SELECT doc_id FROM IDENTIFIER(:catalog || '.' || :schema || '.parsed_text'))
    QUALIFY :sample = 'all' OR row_number() OVER (PARTITION BY d.type ORDER BY d.doc_id) <= TRY_CAST(:sample AS INT)
         OR d.doc_id IN ('news_item-001', 'news_item-010')""", args={**A, "sample": SAMPLE})
    spark.sql("""
    CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :schema || '.triples_raw') AS
    SELECT p.doc_id, ai_query(:endpoint, concat(:prompt, p.text),
                              modelParameters => named_struct('max_tokens', 4000, 'temperature', 0.0)) AS response
    FROM IDENTIFIER(:catalog || '.' || :schema || '.parsed_text') p WHERE p.doc_id IN (SELECT doc_id FROM selected)""",
              args={**A, "endpoint": dbutils.widgets.get("chat_endpoint"), "prompt": prompt})
    spark.sql(r"""
    CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :schema || '.triples_extracted') AS
    SELECT doc_id, t.subject, t.predicate, t.object
    FROM IDENTIFIER(:catalog || '.' || :schema || '.triples_raw')
    LATERAL VIEW explode(from_json(regexp_extract(response, '(?s)\\[.*\\]', 0), 'array<struct<subject:string,predicate:string,object:string>>')) x AS t""", args=A)

if TRIPLES != "skip":
    triples = spark.sql(r"""
WITH g AS (SELECT doc_id, kind, subject, predicate, object, regexp_replace(lower(subject), '[^a-z0-9/#-]', '') AS ns, split_part(subject, '/', 1) AS cls, coalesce(date_strings(object)[0], CAST(TRY_CAST(object AS DECIMAL(18,2)) AS STRING), regexp_replace(lower(object), '[^a-z0-9/#-]', '')) AS no
           FROM IDENTIFIER(:catalog || '.' || :schema || '.ground_truth') WHERE kind IN ('restated', 'new')
             AND doc_id IN (SELECT doc_id FROM IDENTIFIER(:catalog || '.' || :schema || '.triples_raw'))),
fic AS (SELECT DISTINCT regexp_replace(lower(object), '[^a-z0-9]', '') AS name FROM IDENTIFIER(:catalog || '.' || :schema || '.ground_truth') WHERE predicate = 'fictionalName'),
x AS (SELECT doc_id, subject, predicate, object, regexp_replace(lower(subject), '[^a-z0-9/#-]', '') AS ns, split_part(subject, '/', 1) AS cls, coalesce(date_strings(object)[0], CAST(TRY_CAST(object AS DECIMAL(18,2)) AS STRING), regexp_replace(lower(object), '[^a-z0-9/#-]', '')) AS no
      FROM IDENTIFIER(:catalog || '.' || :schema || '.triples_extracted') WHERE subject IS NOT NULL AND predicate IS NOT NULL AND object IS NOT NULL),
gm AS (SELECT g.doc_id, g.kind, g.subject, g.predicate, g.object,
              count(CASE WHEN x.ns = g.ns THEN 1 END) > 0 AS strict_hit, count(x.doc_id) > 0 AS relaxed_hit
       FROM g LEFT JOIN x ON x.doc_id = g.doc_id AND x.cls = g.cls AND x.predicate = g.predicate AND x.no = g.no
       GROUP BY g.doc_id, g.kind, g.subject, g.predicate, g.object),
xm1 AS (SELECT x.doc_id, x.subject, x.predicate, x.object,
               count(CASE WHEN g.ns = x.ns THEN 1 END) > 0 AS strict_ok, count(g.doc_id) > 0 AS relaxed_ok
        FROM x LEFT JOIN g ON g.doc_id = x.doc_id AND g.cls = x.cls AND g.predicate = x.predicate AND g.no = x.no
        GROUP BY x.doc_id, x.subject, x.predicate, x.object),
xm AS (SELECT xm1.doc_id, xm1.subject, xm1.predicate, xm1.object, xm1.strict_ok, xm1.relaxed_ok, count(fic.name) > 0 AS fictional_named
       FROM xm1 LEFT JOIN fic ON fic.name <> '' AND (regexp_replace(lower(xm1.object), '[^a-z0-9]', '') = fic.name
                                                  OR regexp_replace(lower(xm1.subject), '[^a-z0-9]', '') LIKE '%' || fic.name)
       GROUP BY xm1.doc_id, xm1.subject, xm1.predicate, xm1.object, xm1.strict_ok, xm1.relaxed_ok)
SELECT 'recall ' || kind AS measure, count(*) AS n, count(*) FILTER (WHERE strict_hit) AS strict, count(*) FILTER (WHERE relaxed_hit) AS relaxed,
       round(count(*) FILTER (WHERE strict_hit) / count(*), 3) AS strict_rate, round(count(*) FILTER (WHERE relaxed_hit) / count(*), 3) AS relaxed_rate,
       array_join(slice(collect_list(doc_id || ' ' || subject || ' ' || predicate || ' ' || object) FILTER (WHERE NOT relaxed_hit), 1, 10), ' | ') AS examples
FROM gm GROUP BY kind
UNION ALL
SELECT 'precision', count(*), count(*) FILTER (WHERE strict_ok OR fictional_named), count(*) FILTER (WHERE relaxed_ok OR fictional_named),
       round(count(*) FILTER (WHERE strict_ok OR fictional_named) / greatest(count(*), 1), 3),
       round(count(*) FILTER (WHERE relaxed_ok OR fictional_named) / greatest(count(*), 1), 3),
       array_join(slice(collect_list(doc_id || ' ' || subject || ' ' || predicate || ' ' || object) FILTER (WHERE NOT (relaxed_ok OR fictional_named)), 1, 10), ' | ')
FROM xm
ORDER BY measure""", args=A).toPandas()
    display(triples[["measure", "n", "strict", "relaxed", "strict_rate", "relaxed_rate"]])
    p = triples[triples.measure == "precision"].iloc[0]
    FIGURES["free triples, precision strict / relaxed"] = f"{p.strict_rate} / {p.relaxed_rate} of {int(p.n):,}"
    # A sample: the triples the model wrote for one credit memo, beside the facts the document states
    display(spark.sql("""
    SELECT x.subject, x.predicate, x.object,
      EXISTS (SELECT 1 FROM IDENTIFIER(:catalog || '.' || :schema || '.ground_truth') g WHERE g.doc_id = x.doc_id
              AND lower(g.subject) = lower(x.subject) AND g.predicate = x.predicate AND lower(g.object) = lower(x.object)) AS in_the_facts
    FROM IDENTIFIER(:catalog || '.' || :schema || '.triples_extracted') x
    WHERE x.doc_id = (SELECT min(doc_id) FROM IDENTIFIER(:catalog || '.' || :schema || '.triples_extracted') WHERE doc_id LIKE 'credit_memo-%')
    ORDER BY in_the_facts DESC, x.subject, x.predicate LIMIT 15""", args=A))
else:
    print("triples = skip: the free triples are left out")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check: the figures
# MAGIC
# MAGIC With every document and the kit's measured fields (`mode = load`), the figures are the trial's:
# MAGIC
# MAGIC | measure | all 3,000 documents |
# MAGIC |---|---|
# MAGIC | TPC-H tables matching SF100 | 8 of 8 |
# MAGIC | TPC-H facts the documents state | 29,067 checked, 0 mismatched |
# MAGIC | fields, precision / recall | 0.966 / 0.959 |
# MAGIC | references resolved to TPC-H keys | 94.4% of 5,155 |
# MAGIC | resolved keys correct | 4,833 of 4,835 |
# MAGIC | free triples, precision strict / relaxed | 0.536 / 0.590 |
# MAGIC
# MAGIC EDI X12 extraction is about 0.5: EDI prints the buyer's PO number, not the seller's order number, so the order is
# MAGIC reached through the PO (a linked document), not extracted. A run with `mode = run` gives figures close to these,
# MAGIC not equal: the model's answers vary a little.

# COMMAND ----------

import pandas as pd

display(pd.DataFrame(list(FIGURES.items()), columns=["measure", "this run"]))
assert tpch.ok.all(), tpch
assert int(row.mismatched) == 0, row
assert a.prec >= 0.9 and a.recall >= 0.9, a
assert allrow.pct >= 85 and int(right.correct[0]) >= 0.99 * int(right.resolved_keys[0]), (allrow, right)
