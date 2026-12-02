-- Name views (databricks). Replace {tpch} and {kit}, or render with python -m kit.sqlgen.

CREATE OR REPLACE VIEW {kit}.v_customer_names AS
SELECT c.c_custkey,
       r.root || ' ' || d.descriptor || ' ' || sx.suffix                 AS company_name,
       d.industry                                                       AS industry,
       ct.city                                                          AS city,
       fn.name || ' ' || ln.name                                        AS contact_name,
       fn.ascii || '.' || ln.ascii || '@' || lower(r.root) || '-' || replace(lower(d.descriptor), ' ', '-') || t.tld AS contact_email,
       lower(r.root) || '-' || replace(lower(d.descriptor), ' ', '-') || t.tld AS email_domain
FROM {tpch}.customer c
JOIN {kit}.wl_customer_root r     ON r.idx = pmod(xxhash64(CAST(c.c_custkey AS BIGINT), CAST(1 AS BIGINT)), 400)
JOIN {kit}.wl_segment_descriptor d ON d.segment = c.c_mktsegment AND d.idx = pmod(xxhash64(CAST(c.c_custkey AS BIGINT), CAST(2 AS BIGINT)), 8)
JOIN {kit}.wl_nation_suffix sx    ON sx.n_nationkey = c.c_nationkey AND sx.idx = pmod(xxhash64(CAST(c.c_custkey AS BIGINT), CAST(3 AS BIGINT)), 3)
JOIN {kit}.wl_nation_city ct      ON ct.n_nationkey = c.c_nationkey AND ct.idx = pmod(xxhash64(CAST(c.c_custkey AS BIGINT), CAST(4 AS BIGINT)), 10)
JOIN {kit}.wl_first_name fn       ON fn.n_nationkey = c.c_nationkey AND fn.idx = pmod(xxhash64(CAST(c.c_custkey AS BIGINT), CAST(5 AS BIGINT)), 40)
JOIN {kit}.wl_last_name ln        ON ln.n_nationkey = c.c_nationkey AND ln.idx = pmod(xxhash64(CAST(c.c_custkey AS BIGINT), CAST(6 AS BIGINT)), 40)
JOIN {kit}.wl_nation_tld t        ON t.n_nationkey = c.c_nationkey;

CREATE OR REPLACE VIEW {kit}.v_supplier_names AS
SELECT s.s_suppkey,
       r.root || ' ' || l.descriptor || ' ' || sx.suffix                 AS company_name,
       l.specialty                                                      AS specialty,
       ct.city                                                          AS city,
       fn.name || ' ' || ln.name                                        AS account_manager,
       fn.ascii || '.' || ln.ascii || '@' || lower(r.root) || '-' || replace(lower(l.descriptor), ' ', '-') || t.tld AS account_manager_email
FROM {tpch}.supplier s
JOIN {kit}.wl_supplier_root r     ON r.idx = pmod(xxhash64(CAST(s.s_suppkey AS BIGINT), CAST(11 AS BIGINT)), 300)
JOIN {kit}.wl_supplier_line l     ON l.idx = pmod(xxhash64(CAST(s.s_suppkey AS BIGINT), CAST(12 AS BIGINT)), 12)
JOIN {kit}.wl_nation_suffix sx    ON sx.n_nationkey = s.s_nationkey AND sx.idx = pmod(xxhash64(CAST(s.s_suppkey AS BIGINT), CAST(13 AS BIGINT)), 3)
JOIN {kit}.wl_nation_city ct      ON ct.n_nationkey = s.s_nationkey AND ct.idx = pmod(xxhash64(CAST(s.s_suppkey AS BIGINT), CAST(14 AS BIGINT)), 10)
JOIN {kit}.wl_first_name fn       ON fn.n_nationkey = s.s_nationkey AND fn.idx = pmod(xxhash64(CAST(s.s_suppkey AS BIGINT), CAST(15 AS BIGINT)), 40)
JOIN {kit}.wl_last_name ln        ON ln.n_nationkey = s.s_nationkey AND ln.idx = pmod(xxhash64(CAST(s.s_suppkey AS BIGINT), CAST(16 AS BIGINT)), 40)
JOIN {kit}.wl_nation_tld t        ON t.n_nationkey = s.s_nationkey;

CREATE OR REPLACE VIEW {kit}.v_part_names AS
SELECT p.p_partkey,
       b.brand_name || ' ' || g.label || ' ' || lower(split_part(p.p_type, ' ', 2)) || ' ' || lower(split_part(p.p_type, ' ', 3))
         || ' ' || nn.noun || ', size ' || CAST(p.p_size AS STRING) || ', ' || cs.label || ' ' || lower(split_part(p.p_container, ' ', 2)) AS product_name,
       b.brand_name                                                      AS brand_name,
       m.maker_name                                                      AS maker_name,
       lower(split_part(p.p_type, ' ', 2))                               AS finish,
       lower(split_part(p.p_type, ' ', 3))                               AS material,
       nn.noun                                                           AS product_noun
FROM {tpch}.part p
JOIN {kit}.wl_brand b           ON b.p_brand = p.p_brand
JOIN {kit}.wl_manufacturer m    ON m.p_mfgr = p.p_mfgr
JOIN {kit}.wl_type_grade g      ON g.word = split_part(p.p_type, ' ', 1)
JOIN {kit}.wl_container_size cs ON cs.word = split_part(p.p_container, ' ', 1)
JOIN {kit}.wl_part_noun nn      ON nn.idx = pmod(xxhash64(CAST(p.p_partkey AS BIGINT), CAST(21 AS BIGINT)), 16);

CREATE OR REPLACE VIEW {kit}.v_clerk_names AS
SELECT 'Clerk#' || lpad(CAST(k.clerk_no AS STRING), 9, '0')            AS o_clerk,
       fn.name || ' ' || ln.name                                         AS clerk_name,
       fn.ascii || '.' || ln.ascii || '@arvenholt.example'                   AS clerk_email
FROM (SELECT id AS clerk_no FROM range(1, 100001)) k
JOIN {kit}.wl_first_name fn ON fn.n_nationkey = 24 AND fn.idx = pmod(xxhash64(CAST(k.clerk_no AS BIGINT), CAST(31 AS BIGINT)), 40)
JOIN {kit}.wl_last_name ln  ON ln.n_nationkey = 24 AND ln.idx = pmod(xxhash64(CAST(k.clerk_no AS BIGINT), CAST(32 AS BIGINT)), 40);
