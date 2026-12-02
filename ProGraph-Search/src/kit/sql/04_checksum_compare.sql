-- Step 1a: TPC-H checksum (databricks) against the expected SF100 values. Every row must say ok = true.
WITH got AS (
SELECT 'region' AS table_name, count(*) AS row_count, CAST(sum(CAST(xxhash64(CAST(r_regionkey AS BIGINT)) AS DECIMAL(38,0))) AS DECIMAL(38,0)) AS hash_sum FROM {tpch}.region
UNION ALL
SELECT 'nation' AS table_name, count(*) AS row_count, CAST(sum(CAST(xxhash64(CAST(n_nationkey AS BIGINT), CAST(n_regionkey AS BIGINT)) AS DECIMAL(38,0))) AS DECIMAL(38,0)) AS hash_sum FROM {tpch}.nation
UNION ALL
SELECT 'supplier' AS table_name, count(*) AS row_count, CAST(sum(CAST(xxhash64(CAST(s_suppkey AS BIGINT), CAST(s_nationkey AS BIGINT), CAST(round(s_acctbal * 100) AS BIGINT)) AS DECIMAL(38,0))) AS DECIMAL(38,0)) AS hash_sum FROM {tpch}.supplier
UNION ALL
SELECT 'customer' AS table_name, count(*) AS row_count, CAST(sum(CAST(xxhash64(CAST(c_custkey AS BIGINT), CAST(c_nationkey AS BIGINT), CAST(round(c_acctbal * 100) AS BIGINT)) AS DECIMAL(38,0))) AS DECIMAL(38,0)) AS hash_sum FROM {tpch}.customer
UNION ALL
SELECT 'part' AS table_name, count(*) AS row_count, CAST(sum(CAST(xxhash64(CAST(p_partkey AS BIGINT), CAST(p_size AS BIGINT), CAST(round(p_retailprice * 100) AS BIGINT)) AS DECIMAL(38,0))) AS DECIMAL(38,0)) AS hash_sum FROM {tpch}.part
UNION ALL
SELECT 'partsupp' AS table_name, count(*) AS row_count, CAST(sum(CAST(xxhash64(CAST(ps_partkey AS BIGINT), CAST(ps_suppkey AS BIGINT), CAST(ps_availqty AS BIGINT), CAST(round(ps_supplycost * 100) AS BIGINT)) AS DECIMAL(38,0))) AS DECIMAL(38,0)) AS hash_sum FROM {tpch}.partsupp
UNION ALL
SELECT 'orders' AS table_name, count(*) AS row_count, CAST(sum(CAST(xxhash64(CAST(o_orderkey AS BIGINT), CAST(o_custkey AS BIGINT), CAST(round(o_totalprice * 100) AS BIGINT), CAST(datediff(o_orderdate, DATE '1970-01-01') AS BIGINT)) AS DECIMAL(38,0))) AS DECIMAL(38,0)) AS hash_sum FROM {tpch}.orders
UNION ALL
SELECT 'lineitem' AS table_name, count(*) AS row_count, CAST(sum(CAST(xxhash64(CAST(l_orderkey AS BIGINT), CAST(l_linenumber AS BIGINT), CAST(l_partkey AS BIGINT), CAST(l_suppkey AS BIGINT), CAST(round(l_quantity * 100) AS BIGINT), CAST(round(l_extendedprice * 100) AS BIGINT), CAST(round(l_discount * 100) AS BIGINT), CAST(datediff(l_shipdate, DATE '1970-01-01') AS BIGINT), CAST(datediff(l_receiptdate, DATE '1970-01-01') AS BIGINT)) AS DECIMAL(38,0))) AS DECIMAL(38,0)) AS hash_sum FROM {tpch}.lineitem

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
ORDER BY e.table_name;
