# Databricks notebook source
# MAGIC %md
# MAGIC # 06 Search, then the graph: from a question to the orders the documents put at risk
# MAGIC
# MAGIC 1. **Installs ProGraph** from wheels on a volume (no package index needed).
# MAGIC 2. **Searches** the documents with `secure_search` (on Lakehouse RT when `SEARCH_WAREHOUSE_ID` names one).
# MAGIC 3. **Shows the facts** 03b resolved for the hits (`doc_facts`): event type, nation key, start and end.
# MAGIC 4. **Asks the graph**, with ProGraph and SPARQL: which key-account orders had a sea-freight line in transit
# MAGIC    through each strike the search found, with the customer or the supplier in the strike's nation?
# MAGIC
# MAGIC Every step runs as you: the row filters decide which chunks, facts and documents you see, so a reader not
# MAGIC cleared for a strike article gets neither the article nor its orders.
# MAGIC
# MAGIC **Key accounts.** `KEY_ACCOUNTS = "rule"` (default) rebuilds the earlier kit's 300 key accounts from TPC-H by its
# MAGIC own rule (the same list); `"documents"` takes the customers whose numbers the documents print. Every customer and
# MAGIC supplier gets the company name the documents print: the earlier kit's word lists, built from code by `_wordlists`
# MAGIC with Faker `FAKER_VERSION` (add its wheel to the wheels volume), and its name views. 06 writes `key_accounts`, the
# MAGIC `wl_*` tables, `customer_names`, `supplier_names` (once) and the views `graph_customers` and `graph_suppliers`. Set
# MAGIC `GRAPH_KIT_SCHEMA` to use the earlier kit's `customer_ka` and `supplier_n` instead.
# MAGIC
# MAGIC **Needs.** In `_config`: `TPCH_SCHEMA` and `GRAPH_WAREHOUSE_ID`, a serverless or Pro SQL warehouse: ProGraph connects
# MAGIC through the SQL connector, whose protocol Lakehouse RT does not accept. Search still runs on Lakehouse RT. The ProGraph
# MAGIC wheels in `PROGRAPH_WHEELS` (default `/Volumes/<catalog>/<schema>/wheels`): the 16 `.whl` files of
# MAGIC `wheels.zip` from https://github.com/bgiesbrecht/databricks/releases/tag/prograph-search-675a293 (download it,
# MAGIC unzip it, upload the `.whl` files to the volume). TPC-H and the earlier kit's tables are only read.

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

import os, subprocess, sys

WHEELS = PROGRAPH_WHEELS or f"/Volumes/{CATALOG}/{SCHEMA}/wheels"
if not os.path.isdir(WHEELS) or not [f for f in os.listdir(WHEELS) if f.startswith("prograph-")]:
    raise FileNotFoundError(f"No ProGraph wheel in {WHEELS}. Download wheels.zip from "
                            "https://github.com/bgiesbrecht/databricks/releases/tag/prograph-search-675a293, unzip it "
                            f"and upload its .whl files to {WHEELS} (CREATE VOLUME IF NOT EXISTS {S}.wheels first).")
pkgs = [f"prograph=={PROGRAPH_VERSION}", "databricks-sql-connector"]
if not GRAPH_KIT_SCHEMA:   # the company names are built from code with Faker (see _wordlists)
    assert [f for f in os.listdir(WHEELS) if f.startswith(f"faker-{FAKER_VERSION}")], (
        f"No faker-{FAKER_VERSION} wheel in {WHEELS}: add faker-{FAKER_VERSION}-py3-none-any.whl (pypi.org/project/Faker)")
    pkgs.append(f"faker=={FAKER_VERSION}")
subprocess.check_call([sys.executable, "-m", "pip", "install", "-q", "--no-index", "--find-links", WHEELS, *pkgs])
dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

# MAGIC %run ./_wordlists

# COMMAND ----------

QUESTION = "dock strike in Hamburg"
K = 5

GRAPH_WH = GRAPH_WAREHOUSE_ID
assert GRAPH_WH, "Set GRAPH_WAREHOUSE_ID in _config: a serverless or Pro SQL warehouse"
from importlib.metadata import version
print("ProGraph", version("prograph"), "| graph SQL on warehouse", GRAPH_WH)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Search

# COMMAND ----------

hits, note = secure_search(QUESTION, k=K)
print(note)
display(hits)
doc_ids = list(dict.fromkeys(hits["doc_id"])) if len(hits) else []
print("documents found:", doc_ids)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. The facts 03b resolved for them

# COMMAND ----------

if doc_ids:
    ids = ", ".join(sql_str(d) for d in doc_ids)
    display(spark.sql(f"""SELECT f.doc_id, f.doc_type, f.level, f.event_type, f.event_nation_key, n.n_name AS nation,
           f.country_printed_as, f.port, f.event_start, f.event_end
    FROM {S}.doc_facts f LEFT JOIN {TPCH_SCHEMA}.nation n ON n.n_nationkey = f.event_nation_key
    WHERE f.doc_id IN ({ids}) ORDER BY f.doc_id"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. The graph: ProGraph, SPARQL
# MAGIC
# MAGIC The ProGraph-Search A1 mapping, with the Document node read from `doc_facts` (03b), customers and suppliers from
# MAGIC the views above (or the earlier kit's tables), the rest from TPC-H.

# COMMAND ----------

import tempfile, yaml
from databricks import sql as dbsql
from databricks.sdk.core import Config
from prograph import ProGraph
from prograph.config import load_config

MAPPING = """
version: "1.0"
graph:
  name: tpch_documents_a1
variables:
  tpch: main
  kit: main
sources:
  customer: {table: "${var.kit}.customer_ka"}     # customer + company_name + key_account (notebook 05)
  supplier: {table: "${var.kit}.supplier_n"}      # supplier + company_name
  orders: {table: "${var.tpch}.orders"}
  lineitem: {table: "${var.tpch}.lineitem"}
  part: {table: "${var.tpch}.part"}
  partsupp: {table: "${var.tpch}.partsupp"}
  nation: {table: "${var.tpch}.nation"}
  region: {table: "${var.tpch}.region"}
  doc_fields: {table: "${var.kit}.doc_fields"}
  doc_lines: {table: "${var.kit}.doc_lines"}

nodes:
  - label: Customer
    source: customer
    id_column: c_custkey
    iri_template: "http://lod2.eu/schemas/rdfh/customer/{c_custkey}"
    class_iri: "http://lod2.eu/schemas/rdfh#customer"
    keys: trusted
    properties: {c_name: c_name, c_mktsegment: c_mktsegment, c_acctbal: c_acctbal, company_name: company_name,
                 key_account: key_account}
  - label: Orders
    source: orders
    id_column: o_orderkey
    iri_template: "http://lod2.eu/schemas/rdfh/orders/{o_orderkey}"
    class_iri: "http://lod2.eu/schemas/rdfh#orders"
    keys: trusted
    properties: {o_orderstatus: o_orderstatus, o_ordertotalprice: o_totalprice, o_orderdate: o_orderdate,
                 o_orderpriority: o_orderpriority, o_clerk: o_clerk}
  - label: Lineitem
    source: lineitem
    id_column: [l_orderkey, l_linenumber]
    iri_template: "http://lod2.eu/schemas/rdfh/lineitem/{l_orderkey}_{l_linenumber}"
    class_iri: "http://lod2.eu/schemas/rdfh#lineitem"
    keys: trusted
    properties: {l_linequantity: l_quantity, l_lineextendedprice: l_extendedprice, l_linediscount: l_discount,
                 l_linetax: l_tax, l_returnflag: l_returnflag, l_linestatus: l_linestatus, l_shipdate: l_shipdate,
                 l_commitdate: l_commitdate, l_receiptdate: l_receiptdate, l_shipmode: l_shipmode,
                 l_shipinstruct: l_shipinstruct}
  - label: Part
    source: part
    id_column: p_partkey
    iri_template: "http://lod2.eu/schemas/rdfh/part/{p_partkey}"
    class_iri: "http://lod2.eu/schemas/rdfh#part"
    keys: trusted
    properties: {p_name: p_name, p_mfgr: p_mfgr, p_brand: p_brand, p_type: p_type, p_size: p_size,
                 p_container: p_container, p_retailprice: p_retailprice}
  - label: Partsupp
    source: partsupp
    id_column: [ps_partkey, ps_suppkey]
    iri_template: "http://lod2.eu/schemas/rdfh/partsupp/{ps_partkey}_{ps_suppkey}"
    class_iri: "http://lod2.eu/schemas/rdfh#partsupp"
    keys: trusted
    properties: {ps_availqty: ps_availqty, ps_supplycost: ps_supplycost}
  - label: Supplier
    source: supplier
    id_column: s_suppkey
    iri_template: "http://lod2.eu/schemas/rdfh/supplier/{s_suppkey}"
    class_iri: "http://lod2.eu/schemas/rdfh#supplier"
    keys: trusted
    properties: {s_name: s_name, s_acctbal: s_acctbal, company_name: company_name}
  - label: Nation
    source: nation
    id_column: n_nationkey
    iri_template: "http://lod2.eu/schemas/rdfh/nation/{n_nationkey}"
    class_iri: "http://lod2.eu/schemas/rdfh#nation"
    keys: trusted
    properties: {n_name: n_name}
  - label: Region
    source: region
    id_column: r_regionkey
    iri_template: "http://lod2.eu/schemas/rdfh/region/{r_regionkey}"
    class_iri: "http://lod2.eu/schemas/rdfh#region"
    keys: trusted
    properties: {r_name: r_name}
  - label: Document
    source: doc_fields
    id_column: doc_id
    iri_template: "http://example.org/arvenholt/doc/{doc_id}"
    class_iri: "http://example.org/arvenholt#Document"
    keys: trusted
    properties: {doc_type: doc_type, doc_date: doc_date, title: title, doc_number: doc_number,
                 amount: amount, amount_claimed: amount_claimed, event_type: event_type, port: port,
                 event_start: event_start, event_end: event_end, material: material, brand: brand,
                 period_from: period_from, period_to: period_to, effective_date: effective_date,
                 deadline: deadline, carrier: carrier, vessel: vessel, complaint_code: complaint_code,
                 complaint: complaint, sentiment: sentiment, reason: reason,
                 order_method: order_method, cust_method: cust_method, supp_method: supp_method}

relationships:
  - {type: C_HAS_NATION, source: customer, start_node: {label: Customer, column: c_custkey}, end_node: {label: Nation, column: c_nationkey}}
  - {type: O_HAS_CUSTOMER, source: orders, start_node: {label: Orders, column: o_orderkey}, end_node: {label: Customer, column: o_custkey}}
  - type: L_HAS_ORDER
    source: lineitem
    start_node: {label: Lineitem, column: [l_orderkey, l_linenumber]}
    end_node: {label: Orders, column: l_orderkey}
  - type: L_HAS_PART
    source: lineitem
    start_node: {label: Lineitem, column: [l_orderkey, l_linenumber]}
    end_node: {label: Part, column: l_partkey}
  - type: L_HAS_SUPPLIER
    source: lineitem
    start_node: {label: Lineitem, column: [l_orderkey, l_linenumber]}
    end_node: {label: Supplier, column: l_suppkey}
  - type: PS_HAS_PART
    source: partsupp
    start_node: {label: Partsupp, column: [ps_partkey, ps_suppkey]}
    end_node: {label: Part, column: ps_partkey}
  - type: PS_HAS_SUPPLIER
    source: partsupp
    start_node: {label: Partsupp, column: [ps_partkey, ps_suppkey]}
    end_node: {label: Supplier, column: ps_suppkey}
  - {type: S_HAS_NATION, source: supplier, start_node: {label: Supplier, column: s_suppkey}, end_node: {label: Nation, column: s_nationkey}}
  - {type: N_HAS_REGION, source: nation, start_node: {label: Nation, column: n_nationkey}, end_node: {label: Region, column: n_regionkey}}
  - {type: ABOUT_ORDER, source: doc_fields, start_node: {label: Document, column: doc_id}, end_node: {label: Orders, column: order_key}}
  - {type: ABOUT_CUSTOMER, source: doc_fields, start_node: {label: Document, column: doc_id}, end_node: {label: Customer, column: cust_key}}
  - {type: ABOUT_SUPPLIER, source: doc_fields, start_node: {label: Document, column: doc_id}, end_node: {label: Supplier, column: supp_key}}
  - {type: ABOUT_NATION, source: doc_fields, start_node: {label: Document, column: doc_id}, end_node: {label: Nation, column: event_nation_key}}
  - type: ABOUT_LINEITEM
    source: doc_lines
    start_node: {label: Document, column: doc_id}
    end_node: {label: Lineitem, column: [l_orderkey, l_linenumber]}

rdf:
  vocab_iri: "http://lod2.eu/schemas/rdfh#"
  auto_generate: true
"""
if GRAPH_KIT_SCHEMA:   # the earlier kit's customers (its key accounts and company names) and suppliers
    customers, suppliers = f"{GRAPH_KIT_SCHEMA}.customer_ka", f"{GRAPH_KIT_SCHEMA}.supplier_n"
else:                  # from TPC-H and the documents
    assert KEY_ACCOUNTS in ("rule", "documents"), KEY_ACCOUNTS
    # The earlier kit's key accounts (its kit/focus.py): in six nations, customers with at least 3 orders from
    # 1994-07-01 to 1996-06-30, then the first 10 per nation and segment by a fixed hash. Rebuilt from TPC-H alone,
    # it is the same 300 customers.
    rule = f"""SELECT c_custkey FROM (
      SELECT c.c_custkey, row_number() OVER (PARTITION BY c.c_nationkey, c.c_mktsegment
                                             ORDER BY xxhash64(CAST(c.c_custkey AS BIGINT), CAST(99 AS BIGINT))) AS rk
      FROM {TPCH_SCHEMA}.customer c JOIN {TPCH_SCHEMA}.orders o ON o.o_custkey = c.c_custkey
      WHERE c.c_nationkey IN (6, 7, 23, 2, 24, 12) AND o.o_orderdate BETWEEN DATE '1994-07-01' AND DATE '1996-06-30'
      GROUP BY c.c_custkey, c.c_nationkey, c.c_mktsegment HAVING count(*) >= 3) WHERE rk <= 10"""
    numbered = f"SELECT DISTINCT cust_key FROM {S}.doc_facts WHERE cust_key IS NOT NULL"
    spark.sql(f"""CREATE OR REPLACE TABLE {S}.key_accounts COMMENT 'Key accounts for 06 (KEY_ACCOUNTS = {KEY_ACCOUNTS})'
                  AS {rule if KEY_ACCOUNTS == 'rule' else numbered.replace('cust_key', 'cust_key AS c_custkey', 1)}""")
    # The company names the documents print: the earlier kit's word lists (built from code, _wordlists) and its name
    # views, pmod(xxhash64(key, salt), n). Built once into customer_names and supplier_names.
    if not (spark.catalog.tableExists(f"{S}.customer_names") and spark.catalog.tableExists(f"{S}.supplier_names")):
        import pandas as pd
        for name, cols in build().items():
            spark.createDataFrame(pd.DataFrame(cols)).write.mode("overwrite").option("overwriteSchema", "true") \
                .saveAsTable(f"{S}.{name}")
        spark.sql(f"""CREATE OR REPLACE TABLE {S}.customer_names COMMENT 'The earlier kit company name of every TPC-H customer' AS
        SELECT c.c_custkey, r.root || ' ' || d.descriptor || ' ' || sx.suffix AS company_name
        FROM {TPCH_SCHEMA}.customer c
        JOIN {S}.wl_customer_root r      ON r.idx = pmod(xxhash64(CAST(c.c_custkey AS BIGINT), CAST(1 AS BIGINT)), 400)
        JOIN {S}.wl_segment_descriptor d ON d.segment = c.c_mktsegment AND d.idx = pmod(xxhash64(CAST(c.c_custkey AS BIGINT), CAST(2 AS BIGINT)), 8)
        JOIN {S}.wl_nation_suffix sx     ON sx.n_nationkey = c.c_nationkey AND sx.idx = pmod(xxhash64(CAST(c.c_custkey AS BIGINT), CAST(3 AS BIGINT)), 3)""")
        spark.sql(f"""CREATE OR REPLACE TABLE {S}.supplier_names COMMENT 'The earlier kit company name of every TPC-H supplier' AS
        SELECT s.s_suppkey, r.root || ' ' || l.descriptor || ' ' || sx.suffix AS company_name
        FROM {TPCH_SCHEMA}.supplier s
        JOIN {S}.wl_supplier_root r  ON r.idx = pmod(xxhash64(CAST(s.s_suppkey AS BIGINT), CAST(11 AS BIGINT)), 300)
        JOIN {S}.wl_supplier_line l  ON l.idx = pmod(xxhash64(CAST(s.s_suppkey AS BIGINT), CAST(12 AS BIGINT)), 12)
        JOIN {S}.wl_nation_suffix sx ON sx.n_nationkey = s.s_nationkey AND sx.idx = pmod(xxhash64(CAST(s.s_suppkey AS BIGINT), CAST(13 AS BIGINT)), 3)""")
        print("company names built:", spark.table(f"{S}.customer_names").count(), "customers,",
              spark.table(f"{S}.supplier_names").count(), "suppliers")
    spark.sql(f"""CREATE OR REPLACE VIEW {S}.graph_customers
    COMMENT 'TPC-H customers with their company names (customer_names) and key_account (key_accounts)'
    AS SELECT c.*, n.company_name, k.c_custkey IS NOT NULL AS key_account
    FROM {TPCH_SCHEMA}.customer c JOIN {S}.customer_names n ON n.c_custkey = c.c_custkey
    LEFT JOIN {S}.key_accounts k ON k.c_custkey = c.c_custkey""")
    spark.sql(f"""CREATE OR REPLACE VIEW {S}.graph_suppliers COMMENT 'TPC-H suppliers with their company names'
    AS SELECT s.*, n.company_name FROM {TPCH_SCHEMA}.supplier s JOIN {S}.supplier_names n ON n.s_suppkey = s.s_suppkey""")
    customers, suppliers = f"{S}.graph_customers", f"{S}.graph_suppliers"
    n_ka = spark.table(f"{S}.key_accounts").count()
    print(f"key accounts ({KEY_ACCOUNTS}): {n_ka} customers")

m = yaml.safe_load(MAPPING)
m["sources"]["customer"] = {"table": customers}
m["sources"]["supplier"] = {"table": suppliers}
m["sources"]["doc_fields"] = {"table": f"{S}.doc_facts"}
m["sources"]["doc_lines"] = {"table": f"{S}.doc_facts_lines"}
path = tempfile.NamedTemporaryFile("w", suffix=".yaml", delete=False).name
yaml.safe_dump(m, open(path, "w"), sort_keys=False)

# The connector speaks Thrift, which Lakehouse RT does not accept: the graph's SQL needs a SQL warehouse.
wh_type = str(vs_client().warehouses.get(GRAPH_WH).warehouse_type or "")
assert "REALTIME" not in wh_type.upper(), (
    f"Warehouse {GRAPH_WH} is Lakehouse RT, which the SQL connector cannot use. Set GRAPH_WAREHOUSE_ID in _config to a "
    "serverless or Pro SQL warehouse (search stays on SEARCH_WAREHOUSE_ID).")
cfg = Config()
conn = dbsql.connect(server_hostname=cfg.host.replace("https://", ""), http_path=f"/sql/1.0/warehouses/{GRAPH_WH}",
                     credentials_provider=lambda: cfg.authenticate)
engine = ProGraph(backend="databricks_sql", connection=conn,
                  schema=load_config(path, variables={"tpch": TPCH_SCHEMA, "kit": S}).to_schema())

# COMMAND ----------

# For each strike among the documents found: the key-account customers with a sea-freight line in transit while it
# lasts, the customer or the supplier being in the strike's nation, and their orders.
values = " ".join(f"<http://example.org/arvenholt/doc/{d}>" for d in doc_ids) or "<http://example.org/arvenholt/doc/none>"
SPARQL = """PREFIX rdfh: <http://lod2.eu/schemas/rdfh#>
PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>
SELECT ?strike_doc ?order ?ordered ?shipped ?received ?customer_nation ?supplier_nation ?company WHERE {
  VALUES ?d { %s }
  ?d rdfh:event_type "strike" ; rdfh:aboutNation ?nat ; rdfh:event_start ?start ; rdfh:event_end ?end .
  ?li a rdfh:lineitem ; rdfh:lHasOrder ?o ; rdfh:lHasSupplier ?supp ;
      rdfh:l_shipdate ?shipped ; rdfh:l_receiptdate ?received ; rdfh:l_shipmode "SHIP" .
  ?o rdfh:oHasCustomer ?cust ; rdfh:o_orderdate ?ordered .
  ?cust rdfh:key_account true ; rdfh:cHasNation ?cn ; rdfh:company_name ?company .
  ?supp rdfh:sHasNation ?sn .
  ?cn rdfh:n_name ?customer_nation . ?sn rdfh:n_name ?supplier_nation .
  FILTER ((?cn = ?nat || ?sn = ?nat) && ?shipped <= ?end && ?received >= ?start
          && ?ordered >= "1994-07-01"^^xsd:date && ?ordered <= "1996-06-30"^^xsd:date)
  BIND (STRAFTER(STR(?d), "/doc/") AS ?strike_doc)
  BIND (STRAFTER(STR(?o), "/orders/") AS ?order)
} ORDER BY ?strike_doc ?shipped""" % values
print(SPARQL)

# COMMAND ----------

import time
import pandas as pd

t = time.time()
rows = engine.execute(SPARQL, language="sparql", return_type="list")
took = time.time() - t
plain = lambda v: v.get("value") if isinstance(v, dict) else v
orders = pd.DataFrame([{k: plain(v) for k, v in r.items()} for r in rows])
print(f"{len(orders)} order lines in {took:.1f} s; the SQL ProGraph generated: "
      f"{len(engine.to_sql(SPARQL, language='sparql')):,} characters")
display(orders)
if len(orders):
    display(orders.groupby("strike_doc").agg(orders=("order", "nunique"), customers=("company", "nunique")).reset_index())
else:
    print("No strike among the documents found, or none you may read.")
