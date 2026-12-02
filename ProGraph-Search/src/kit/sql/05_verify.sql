-- Step 1: match the pilot's ground truth against TPC-H (databricks). One row per check family, then ALL.
WITH gt AS (SELECT doc_id, subject, predicate, object, kind FROM {kit}.ground_truth),
r AS (SELECT * FROM gt WHERE kind = 'restated'),
-- the call-notes aggregates are over the twelve months to the call date recorded in the same document
call_dates AS (SELECT DISTINCT r.doc_id, TRY_CAST(split_part(r.subject, '/', 2) AS BIGINT) AS ck, CAST(g.object AS DATE) AS d
         FROM r JOIN gt g ON g.doc_id = r.doc_id AND g.predicate = 'discussedOn'
         WHERE r.predicate IN ('ordersLast12Months', 'orderValueLast12Months', 'lateLinesLast12Months')),
ao AS (SELECT a.doc_id, a.ck, o.o_orderkey, o.o_totalprice FROM call_dates a JOIN {tpch}.orders o ON o.o_custkey = a.ck AND o.o_orderdate > date_add(a.d, -365) AND o.o_orderdate <= a.d),
ag AS (SELECT x.doc_id, x.ck, CAST(x.n_orders AS STRING) AS n_orders, CAST(CAST(x.value AS DECIMAL(18,2)) AS STRING) AS value, CAST(coalesce(y.late, 0) AS STRING) AS late
       FROM (SELECT doc_id, ck, count(*) AS n_orders, sum(o_totalprice) AS value FROM ao GROUP BY doc_id, ck) x
       LEFT JOIN (SELECT ao.doc_id, ao.ck, count(*) AS late FROM ao JOIN {tpch}.lineitem l ON l.l_orderkey = ao.o_orderkey
                  WHERE l.l_receiptdate > l.l_commitdate GROUP BY ao.doc_id, ao.ck) y ON y.doc_id = x.doc_id AND y.ck = x.ck),
refs AS (SELECT DISTINCT ref, split_part(ref, '/', 1) AS cls FROM (
          SELECT subject AS ref FROM gt WHERE kind = 'new' UNION ALL SELECT object FROM gt WHERE kind = 'new') u
        WHERE split_part(ref, '/', 1) IN ('Customer', 'Supplier', 'Part', 'PartSupplier', 'LineItem', 'Order', 'Nation')),
checks AS (
  SELECT 'LineItem.' || r.predicate AS family, r.subject, r.object AS expected, CASE r.predicate WHEN 'commitDate' THEN CAST(l.l_commitdate AS STRING) WHEN 'discount' THEN CAST(CAST(l.l_discount AS DECIMAL(18,2)) AS STRING) WHEN 'extendedPrice' THEN CAST(CAST(l.l_extendedprice AS DECIMAL(18,2)) AS STRING) WHEN 'lineOf' THEN 'Order/' || CAST(l.l_orderkey AS STRING) WHEN 'ofPart' THEN 'Part/' || CAST(l.l_partkey AS STRING) WHEN 'quantity' THEN CAST(CAST(l.l_quantity AS BIGINT) AS STRING) WHEN 'receiptDate' THEN CAST(l.l_receiptdate AS STRING) WHEN 'returnFlag' THEN l.l_returnflag WHEN 'shipDate' THEN CAST(l.l_shipdate AS STRING) WHEN 'shipInstruct' THEN l.l_shipinstruct WHEN 'shipMode' THEN l.l_shipmode WHEN 'suppliedBy' THEN 'Supplier/' || CAST(l.l_suppkey AS STRING) WHEN 'tax' THEN CAST(CAST(l.l_tax AS DECIMAL(18,2)) AS STRING) END AS actual
  FROM r LEFT JOIN {tpch}.lineitem l ON l.l_orderkey = TRY_CAST(split_part(split_part(r.subject, '/', 2), '-', 1) AS BIGINT) AND l.l_linenumber = TRY_CAST(split_part(split_part(r.subject, '/', 2), '-', 2) AS BIGINT)
  WHERE r.subject LIKE 'LineItem/%'
  UNION ALL
  SELECT 'Order.' || r.predicate, r.subject, r.object, CASE r.predicate WHEN 'clerk' THEN o.o_clerk WHEN 'orderDate' THEN CAST(o.o_orderdate AS STRING) WHEN 'orderPriority' THEN o.o_orderpriority WHEN 'placedBy' THEN 'Customer/' || CAST(o.o_custkey AS STRING) WHEN 'totalPrice' THEN CAST(CAST(o.o_totalprice AS DECIMAL(18,2)) AS STRING) END
  FROM r LEFT JOIN {tpch}.orders o ON o.o_orderkey = TRY_CAST(split_part(r.subject, '/', 2) AS BIGINT) WHERE r.subject LIKE 'Order/%'
  UNION ALL
  SELECT 'Part.' || r.predicate, r.subject, r.object, CASE r.predicate WHEN 'brand' THEN p.p_brand WHEN 'container' THEN p.p_container WHEN 'manufacturer' THEN p.p_mfgr WHEN 'name' THEN v.product_name WHEN 'partType' THEN p.p_type WHEN 'retailPrice' THEN CAST(CAST(p.p_retailprice AS DECIMAL(18,2)) AS STRING) WHEN 'size' THEN CAST(CAST(p.p_size AS BIGINT) AS STRING) END
  FROM r LEFT JOIN {tpch}.part p ON p.p_partkey = TRY_CAST(split_part(r.subject, '/', 2) AS BIGINT) LEFT JOIN {kit}.v_part_names v ON v.p_partkey = p.p_partkey
  WHERE r.subject LIKE 'Part/%'
  UNION ALL
  SELECT 'PartSupplier.' || r.predicate, r.subject, r.object, CASE r.predicate WHEN 'availableQty' THEN CAST(CAST(ps.ps_availqty AS BIGINT) AS STRING) WHEN 'ofPart' THEN 'Part/' || CAST(ps.ps_partkey AS STRING) WHEN 'suppliedBy' THEN 'Supplier/' || CAST(ps.ps_suppkey AS STRING) WHEN 'supplyCost' THEN CAST(CAST(ps.ps_supplycost AS DECIMAL(18,2)) AS STRING) END
  FROM r LEFT JOIN {tpch}.partsupp ps ON ps.ps_partkey = TRY_CAST(split_part(split_part(r.subject, '/', 2), '-', 1) AS BIGINT) AND ps.ps_suppkey = TRY_CAST(split_part(split_part(r.subject, '/', 2), '-', 2) AS BIGINT)
  WHERE r.subject LIKE 'PartSupplier/%'
  UNION ALL
  SELECT 'Customer.' || r.predicate, r.subject, r.object, CASE r.predicate WHEN 'name' THEN v.company_name WHEN 'inNation' THEN 'Nation/' || CAST(c.c_nationkey AS STRING) WHEN 'hasContact' THEN 'Person/' || v.contact_name WHEN 'ordersLast12Months' THEN ag.n_orders WHEN 'orderValueLast12Months' THEN ag.value WHEN 'lateLinesLast12Months' THEN ag.late END
  FROM r LEFT JOIN {tpch}.customer c ON c.c_custkey = TRY_CAST(split_part(r.subject, '/', 2) AS BIGINT) LEFT JOIN {kit}.v_customer_names v ON v.c_custkey = c.c_custkey
  LEFT JOIN ag ON ag.doc_id = r.doc_id AND ag.ck = c.c_custkey
  WHERE r.subject LIKE 'Customer/%'
  UNION ALL
  SELECT 'Supplier.' || r.predicate, r.subject, r.object, CASE r.predicate WHEN 'name' THEN v.company_name WHEN 'inNation' THEN 'Nation/' || CAST(s.s_nationkey AS STRING) END
  FROM r LEFT JOIN {tpch}.supplier s ON s.s_suppkey = TRY_CAST(split_part(r.subject, '/', 2) AS BIGINT) LEFT JOIN {kit}.v_supplier_names v ON v.s_suppkey = s.s_suppkey
  WHERE r.subject LIKE 'Supplier/%'
  UNION ALL
  SELECT 'Nation.' || r.predicate, r.subject, r.object, CASE r.predicate WHEN 'inRegion' THEN 'Region/' || CAST(n.n_regionkey AS STRING) END
  FROM r LEFT JOIN {tpch}.nation n ON n.n_nationkey = TRY_CAST(split_part(r.subject, '/', 2) AS BIGINT) WHERE r.subject LIKE 'Nation/%'
  UNION ALL
  SELECT 'Clerk.' || r.predicate, r.subject, r.object, CASE r.predicate WHEN 'name' THEN v.clerk_name END
  FROM r LEFT JOIN {kit}.v_clerk_names v ON v.o_clerk = split_part(r.subject, '/', 2) WHERE r.subject LIKE 'Clerk/%'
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
  LEFT JOIN {tpch}.customer tc ON x.cls = 'Customer' AND tc.c_custkey = TRY_CAST(split_part(x.ref, '/', 2) AS BIGINT)
  LEFT JOIN {tpch}.supplier ts ON x.cls = 'Supplier' AND ts.s_suppkey = TRY_CAST(split_part(x.ref, '/', 2) AS BIGINT)
  LEFT JOIN {tpch}.part tp ON x.cls = 'Part' AND tp.p_partkey = TRY_CAST(split_part(x.ref, '/', 2) AS BIGINT)
  LEFT JOIN {tpch}.orders tor ON x.cls = 'Order' AND tor.o_orderkey = TRY_CAST(split_part(x.ref, '/', 2) AS BIGINT)
  LEFT JOIN {tpch}.nation tn ON x.cls = 'Nation' AND tn.n_nationkey = TRY_CAST(split_part(x.ref, '/', 2) AS BIGINT)
  LEFT JOIN {tpch}.partsupp tps ON x.cls = 'PartSupplier' AND tps.ps_partkey = TRY_CAST(split_part(split_part(x.ref, '/', 2), '-', 1) AS BIGINT) AND tps.ps_suppkey = TRY_CAST(split_part(split_part(x.ref, '/', 2), '-', 2) AS BIGINT)
  LEFT JOIN {tpch}.lineitem tl ON x.cls = 'LineItem' AND tl.l_orderkey = TRY_CAST(split_part(split_part(x.ref, '/', 2), '-', 1) AS BIGINT) AND tl.l_linenumber = TRY_CAST(split_part(split_part(x.ref, '/', 2), '-', 2) AS BIGINT)
),
scored AS (SELECT family, subject, expected, actual, coalesce(actual = expected, false) AS ok FROM checks)
SELECT family, total, matched, mismatched, examples FROM (
  SELECT 0 AS o, family, count(*) AS total, count(*) FILTER (WHERE ok) AS matched, count(*) FILTER (WHERE NOT ok) AS mismatched,
         array_join(slice(collect_list(subject || ' expected=' || coalesce(expected, 'NULL') || ' actual=' || coalesce(actual, 'NULL')) FILTER (WHERE NOT ok), 1, 5), ' | ') AS examples
  FROM scored GROUP BY family
  UNION ALL
  SELECT 1, 'ALL', count(*), count(*) FILTER (WHERE ok), count(*) FILTER (WHERE NOT ok), array_join(slice(collect_list(subject || ' expected=' || coalesce(expected, 'NULL') || ' actual=' || coalesce(actual, 'NULL')) FILTER (WHERE NOT ok), 1, 5), ' | ') FROM scored) t
ORDER BY o, family;
