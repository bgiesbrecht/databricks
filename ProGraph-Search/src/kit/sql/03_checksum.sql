-- TPC-H checksum (databricks). Replace {tpch}, or render with python -m kit.sqlgen.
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
ORDER BY table_name;
