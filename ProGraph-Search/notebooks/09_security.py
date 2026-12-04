# Databricks notebook source
# MAGIC %md
# MAGIC # 09 Security (optional): row filters and column masks under the graph
# MAGIC
# MAGIC **This notebook creates Unity Catalog row filters and column masks, on copies of the kit's tables in its own
# MAGIC schema.** The kit's own tables are not changed, and notebooks 07 and 08 read them as before. It creates no group,
# MAGIC user or service principal, and grants nothing: it prints the grants for you to run.
# MAGIC
# MAGIC **What it does.** The same graph as notebook 07, over secured copies, so that each person gets the answer their
# MAGIC groups allow:
# MAGIC - **Programs** are TPC-H's five regions. A customer's program is its nation's region; an order's and a line item's
# MAGIC   are its customer's. A row filter shows a customer, order or line item only to a member of its program's group
# MAGIC   (`program_access`), so no aggregate sums a hidden row.
# MAGIC - **Masks:** a customer's phone shows as `XX-XXX-XXX-dddd` and its account balance as NULL, except to the PII group.
# MAGIC - **Restricted documents:** `doc_acl` marks 150 of the 3,000 documents as CUI (controlled unclassified
# MAGIC   information), readable only by the CUI group: the Hamburg strike article news_item-001, a recall notice and six
# MAGIC   order documents it touches, and 142 more picked by a hash. Every document-derived copy is filtered by it.
# MAGIC - **Link rows need both sides:** a document stays visible, but its order and customer keys are masked to NULL unless
# MAGIC   the target's program is visible, so the graph draws no edge into a hidden program. A document's line (`doc_lines`)
# MAGIC   is shown only when both the document and the line's order are visible.
# MAGIC - **Search, split in two:** a Vector Search index reads around row filters, and none can be built on a filtered
# MAGIC   table. So the public documents' chunks and the CUI documents' chunks are two tables with no policy, each with its
# MAGIC   own index; who may read each is decided by the SELECT grant (the CUI one for the CUI group only).
# MAGIC
# MAGIC **Reads.** The kit's tables (notebooks 01 to 05, and 06 for the triples if you ran it) and TPC-H.
# MAGIC
# MAGIC **Writes,** all in `<catalog>.<schema>`: `program_access`, `doc_acl`; the functions `can_see_program`,
# MAGIC `can_see_doc`, `can_see_doc_line`, `mask_phone`, `mask_acctbal`, `mask_link_key`, `mask_program`; the secured copies
# MAGIC `secure_customer_ka`, `secure_orders`, `secure_lineitem`, `secure_documents`, `secure_parsed_text`,
# MAGIC `secure_chunks`, `secure_extracted`, `secure_extracted_a1`, `secure_triples_extracted`, `secure_doc_fields`,
# MAGIC `secure_doc_lines`, with their filters and masks; `chunks_public` and `chunks_cui`, and their indexes
# MAGIC `chunks_public_idx` and `chunks_cui_idx` on the `vs_endpoint` endpoint.
# MAGIC
# MAGIC **Costs.** No model calls but embedding about 3,000 chunks for the two indexes. It copies TPC-H's orders and line
# MAGIC items (about 22 GB of storage). The whole notebook took about 8 minutes on serverless, the indexes included.
# MAGIC
# MAGIC **The groups** are account groups, named in the widgets: one per program (`<prefix>europe`, `<prefix>asia`,
# MAGIC `<prefix>america`, `<prefix>africa`, `<prefix>middle_east`), the CUI group and the PII group. A group that does not
# MAGIC exist matches no one, so the notebook runs before any group is made.
# MAGIC
# MAGIC **The probe** at the end runs as whoever runs the notebook, and says what that person should see and whether
# MAGIC they do. Run it again as another principal (a member of a program group, of the CUI group, or of none) after the
# MAGIC grants, to see their view.

# COMMAND ----------

# Install from the wheels notebook 00 put on the Volume, with no package index.
import subprocess, sys
dbutils.widgets.text("catalog", "main", "catalog")
dbutils.widgets.text("schema", "prograph_search", "schema")
dbutils.widgets.text("volume", "kit", "volume")
WHEELS = f"/Volumes/{dbutils.widgets.get('catalog')}/{dbutils.widgets.get('schema')}/{dbutils.widgets.get('volume')}/wheels"
subprocess.check_call([sys.executable, "-m", "pip", "install", "-q", "--no-index", "--find-links", WHEELS,
                       "prograph", "databricks-sql-connector", "databricks-vectorsearch"])
dbutils.library.restartPython()

# COMMAND ----------

dbutils.widgets.text("catalog", "main", "catalog")
dbutils.widgets.text("schema", "prograph_search", "schema")
dbutils.widgets.text("volume", "kit", "volume")
dbutils.widgets.text("tpch", "samples.tpch_sf100", "TPC-H SF100 schema")
dbutils.widgets.text("warehouse_id", "", "serverless SQL warehouse id")
dbutils.widgets.text("vs_endpoint", "prograph_search_vs", "Vector Search endpoint")
dbutils.widgets.text("embedding_endpoint", "databricks-gte-large-en", "embedding endpoint")
dbutils.widgets.text("program_group_prefix", "prograph_demo_", "program groups: prefix + region")
dbutils.widgets.text("cui_group", "prograph_demo_cui", "CUI group")
dbutils.widgets.text("pii_group", "prograph_demo_pii", "PII group")

CATALOG, SCHEMA = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
TPCH, WAREHOUSE = dbutils.widgets.get("tpch"), dbutils.widgets.get("warehouse_id")
PREFIX, CUI, PII = (dbutils.widgets.get(w).strip() for w in ("program_group_prefix", "cui_group", "pii_group"))
assert WAREHOUSE, "set the warehouse_id widget"
A = {"catalog": CATALOG, "schema": SCHEMA, "tpch": TPCH, "prefix": PREFIX, "cui": CUI, "pii": PII}
S = f"{CATALOG}.{SCHEMA}"

# A filter or mask is named in ALTER TABLE by its bare name, read in the current schema: so this notebook works in it.
spark.sql("USE CATALOG IDENTIFIER(:catalog)", args=A)
spark.sql("USE SCHEMA IDENTIFIER(:schema)", args=A)


def sql(text, **extra):
    return spark.sql(text, args={**A, **extra})


def exists(table):
    return spark.catalog.tableExists(f"{S}.{table}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Who may see what: programs and documents

# COMMAND ----------

# Which account group may see which program (a TPC-H region name)
sql("""CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :schema || '.program_access')
COMMENT 'Which account group may see which program (a TPC-H region name)' AS
SELECT :prefix || lower(replace(r_name, ' ', '_')) AS group_name, r_name AS program FROM IDENTIFIER(:tpch || '.region')""")

# Per document: public, or CUI readable by the CUI group. Eight picked by hand for the dock-strike story (the Hamburg
# strike news_item-001, the recall notice to a customer it hits, and the order documents of three EUROPE orders it
# hits), then filled to 150 of 3,000 by a hash. A document missing from doc_acl is hidden: fail safe.
sql("""CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :schema || '.doc_acl')
COMMENT 'Per document: public, or CUI readable by the groups listed' AS
WITH hand AS (
  SELECT explode(array('news_item-001', 'recall_notice-006', 'customer_po-123', 'invoice-123', 'order_ack-123',
                       'invoice-045', 'order_ack-045', 'edi_810-039')) AS doc_id),
filled AS (
  SELECT d.doc_id FROM IDENTIFIER(:catalog || '.' || :schema || '.documents') d
  WHERE d.doc_id NOT IN (SELECT doc_id FROM hand)
  ORDER BY sha2(concat('cui:', d.doc_id), 256), d.doc_id
  LIMIT 142),
cui AS (SELECT doc_id, 'hand' AS picked FROM hand UNION ALL SELECT doc_id, 'hash' AS picked FROM filled)
SELECT d.doc_id,
       CASE WHEN c.doc_id IS NULL THEN 'public' ELSE 'CUI' END AS sensitivity,
       CASE WHEN c.doc_id IS NULL THEN CAST(array() AS ARRAY<STRING>) ELSE array(:cui) END AS groups,
       c.picked
FROM IDENTIFIER(:catalog || '.' || :schema || '.documents') d LEFT JOIN cui c ON c.doc_id = d.doc_id""")
display(sql("SELECT * FROM IDENTIFIER(:catalog || '.' || :schema || '.program_access') ORDER BY program"))
display(sql("SELECT sensitivity, picked, count(*) AS documents FROM IDENTIFIER(:catalog || '.' || :schema || '.doc_acl') GROUP BY ALL ORDER BY ALL"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. The checks and masks
# MAGIC
# MAGIC `is_account_group_member` tests the session user's membership of an account group, directly or not. A filter
# MAGIC function cannot read a table that has its own filter or mask: `program_access` and `doc_acl` have neither.

# COMMAND ----------

sql("""CREATE OR REPLACE FUNCTION IDENTIFIER(:catalog || '.' || :schema || '.can_see_program')(p_program STRING)
RETURNS BOOLEAN
COMMENT 'True when the session user is in an account group program_access grants p_program to'
RETURN EXISTS (SELECT 1 FROM IDENTIFIER(:catalog || '.' || :schema || '.program_access') a
               WHERE a.program = p_program AND is_account_group_member(a.group_name))""")

sql("""CREATE OR REPLACE FUNCTION IDENTIFIER(:catalog || '.' || :schema || '.can_see_doc')(p_doc_id STRING)
RETURNS BOOLEAN
COMMENT 'True when the document is public or the session user is in an account group doc_acl lists for it'
RETURN EXISTS (SELECT 1 FROM IDENTIFIER(:catalog || '.' || :schema || '.doc_acl') a
               WHERE a.doc_id = p_doc_id AND (a.sensitivity = 'public' OR exists(a.groups, g -> is_account_group_member(g))))""")

sql("""CREATE OR REPLACE FUNCTION IDENTIFIER(:catalog || '.' || :schema || '.can_see_doc_line')(p_doc_id STRING, p_program STRING, p_orderkey BIGINT)
RETURNS BOOLEAN
COMMENT 'doc_lines row filter: both sides visible (an unresolved line has only the document side)'
RETURN can_see_doc(p_doc_id) AND (p_orderkey IS NULL OR can_see_program(p_program))""")

sql("""CREATE OR REPLACE FUNCTION IDENTIFIER(:catalog || '.' || :schema || '.mask_phone')(p_phone STRING)
RETURNS STRING
COMMENT 'c_phone for the PII group; others see the last four digits only'
RETURN CASE WHEN is_account_group_member(:pii) THEN p_phone
            WHEN p_phone IS NULL THEN NULL
            ELSE concat('XX-XXX-XXX-', right(p_phone, 4)) END""")

sql("""CREATE OR REPLACE FUNCTION IDENTIFIER(:catalog || '.' || :schema || '.mask_acctbal')(p_acctbal DECIMAL(18,2))
RETURNS DECIMAL(18,2)
COMMENT 'c_acctbal for the PII group; others see NULL'
RETURN CASE WHEN is_account_group_member(:pii) THEN p_acctbal END""")

sql("""CREATE OR REPLACE FUNCTION IDENTIFIER(:catalog || '.' || :schema || '.mask_link_key')(p_key BIGINT, p_program STRING)
RETURNS BIGINT
COMMENT 'A resolved order or customer key, NULL unless the target program is visible to the session user'
RETURN CASE WHEN can_see_program(p_program) THEN p_key END""")

sql("""CREATE OR REPLACE FUNCTION IDENTIFIER(:catalog || '.' || :schema || '.mask_program')(p_program STRING)
RETURNS STRING
COMMENT 'A denormalised program column, NULL unless visible to the session user'
RETURN CASE WHEN can_see_program(p_program) THEN p_program END""")
display(sql("SHOW USER FUNCTIONS IN IDENTIFIER(:catalog || '.' || :schema)"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. The secured copies
# MAGIC
# MAGIC A rerun first lifts the copy's policies (a copy made under its own filter would read only what its owner sees),
# MAGIC then replaces the copy, then sets them again (section 4).

# COMMAND ----------

# Each secured copy's row filter and masks (set in section 4), and the statements that lift them.
SET_POLICIES, LIFT_POLICIES = {}, {}
SET_POLICIES["secure_customer_ka"] = [
    "ALTER TABLE IDENTIFIER(:catalog || '.' || :schema || '.secure_customer_ka') SET ROW FILTER can_see_program ON (program)",
    "ALTER TABLE IDENTIFIER(:catalog || '.' || :schema || '.secure_customer_ka') ALTER COLUMN c_phone SET MASK mask_phone",
    "ALTER TABLE IDENTIFIER(:catalog || '.' || :schema || '.secure_customer_ka') ALTER COLUMN c_acctbal SET MASK mask_acctbal",
]
LIFT_POLICIES["secure_customer_ka"] = [
    "ALTER TABLE IDENTIFIER(:catalog || '.' || :schema || '.secure_customer_ka') DROP ROW FILTER",
    "ALTER TABLE IDENTIFIER(:catalog || '.' || :schema || '.secure_customer_ka') ALTER COLUMN c_phone DROP MASK",
    "ALTER TABLE IDENTIFIER(:catalog || '.' || :schema || '.secure_customer_ka') ALTER COLUMN c_acctbal DROP MASK",
]
SET_POLICIES["secure_orders"] = [
    "ALTER TABLE IDENTIFIER(:catalog || '.' || :schema || '.secure_orders') SET ROW FILTER can_see_program ON (program)",
]
LIFT_POLICIES["secure_orders"] = [
    "ALTER TABLE IDENTIFIER(:catalog || '.' || :schema || '.secure_orders') DROP ROW FILTER",
]
SET_POLICIES["secure_lineitem"] = [
    "ALTER TABLE IDENTIFIER(:catalog || '.' || :schema || '.secure_lineitem') SET ROW FILTER can_see_program ON (program)",
]
LIFT_POLICIES["secure_lineitem"] = [
    "ALTER TABLE IDENTIFIER(:catalog || '.' || :schema || '.secure_lineitem') DROP ROW FILTER",
]
SET_POLICIES["secure_documents"] = [
    "ALTER TABLE IDENTIFIER(:catalog || '.' || :schema || '.secure_documents') SET ROW FILTER can_see_doc ON (doc_id)",
]
LIFT_POLICIES["secure_documents"] = [
    "ALTER TABLE IDENTIFIER(:catalog || '.' || :schema || '.secure_documents') DROP ROW FILTER",
]
SET_POLICIES["secure_parsed_text"] = [
    "ALTER TABLE IDENTIFIER(:catalog || '.' || :schema || '.secure_parsed_text') SET ROW FILTER can_see_doc ON (doc_id)",
]
LIFT_POLICIES["secure_parsed_text"] = [
    "ALTER TABLE IDENTIFIER(:catalog || '.' || :schema || '.secure_parsed_text') DROP ROW FILTER",
]
SET_POLICIES["secure_chunks"] = [
    "ALTER TABLE IDENTIFIER(:catalog || '.' || :schema || '.secure_chunks') SET ROW FILTER can_see_doc ON (doc_id)",
]
LIFT_POLICIES["secure_chunks"] = [
    "ALTER TABLE IDENTIFIER(:catalog || '.' || :schema || '.secure_chunks') DROP ROW FILTER",
]
SET_POLICIES["secure_extracted"] = [
    "ALTER TABLE IDENTIFIER(:catalog || '.' || :schema || '.secure_extracted') SET ROW FILTER can_see_doc ON (doc_id)",
]
LIFT_POLICIES["secure_extracted"] = [
    "ALTER TABLE IDENTIFIER(:catalog || '.' || :schema || '.secure_extracted') DROP ROW FILTER",
]
SET_POLICIES["secure_extracted_a1"] = [
    "ALTER TABLE IDENTIFIER(:catalog || '.' || :schema || '.secure_extracted_a1') SET ROW FILTER can_see_doc ON (doc_id)",
]
LIFT_POLICIES["secure_extracted_a1"] = [
    "ALTER TABLE IDENTIFIER(:catalog || '.' || :schema || '.secure_extracted_a1') DROP ROW FILTER",
]
SET_POLICIES["secure_triples_extracted"] = [
    "ALTER TABLE IDENTIFIER(:catalog || '.' || :schema || '.secure_triples_extracted') SET ROW FILTER can_see_doc ON (doc_id)",
]
LIFT_POLICIES["secure_triples_extracted"] = [
    "ALTER TABLE IDENTIFIER(:catalog || '.' || :schema || '.secure_triples_extracted') DROP ROW FILTER",
]
SET_POLICIES["secure_doc_fields"] = [
    "ALTER TABLE IDENTIFIER(:catalog || '.' || :schema || '.secure_doc_fields') SET ROW FILTER can_see_doc ON (doc_id)",
    "ALTER TABLE IDENTIFIER(:catalog || '.' || :schema || '.secure_doc_fields') ALTER COLUMN order_key SET MASK mask_link_key USING COLUMNS (order_program)",
    "ALTER TABLE IDENTIFIER(:catalog || '.' || :schema || '.secure_doc_fields') ALTER COLUMN cust_key SET MASK mask_link_key USING COLUMNS (cust_program)",
    "ALTER TABLE IDENTIFIER(:catalog || '.' || :schema || '.secure_doc_fields') ALTER COLUMN order_program SET MASK mask_program",
    "ALTER TABLE IDENTIFIER(:catalog || '.' || :schema || '.secure_doc_fields') ALTER COLUMN cust_program SET MASK mask_program",
]
LIFT_POLICIES["secure_doc_fields"] = [
    "ALTER TABLE IDENTIFIER(:catalog || '.' || :schema || '.secure_doc_fields') DROP ROW FILTER",
    "ALTER TABLE IDENTIFIER(:catalog || '.' || :schema || '.secure_doc_fields') ALTER COLUMN order_key DROP MASK",
    "ALTER TABLE IDENTIFIER(:catalog || '.' || :schema || '.secure_doc_fields') ALTER COLUMN cust_key DROP MASK",
    "ALTER TABLE IDENTIFIER(:catalog || '.' || :schema || '.secure_doc_fields') ALTER COLUMN order_program DROP MASK",
    "ALTER TABLE IDENTIFIER(:catalog || '.' || :schema || '.secure_doc_fields') ALTER COLUMN cust_program DROP MASK",
]
SET_POLICIES["secure_doc_lines"] = [
    "ALTER TABLE IDENTIFIER(:catalog || '.' || :schema || '.secure_doc_lines') SET ROW FILTER can_see_doc_line ON (doc_id, program, l_orderkey)",
]
LIFT_POLICIES["secure_doc_lines"] = [
    "ALTER TABLE IDENTIFIER(:catalog || '.' || :schema || '.secure_doc_lines') DROP ROW FILTER",
]
for table, statements in LIFT_POLICIES.items():
    if exists(table):
        for statement in statements:
            sql(statement)

# COMMAND ----------

# The TPC-H copies. A customer's program is its nation's region; an order's is its customer's; a line item's its order's.
sql("""CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :schema || '.secure_customer_ka')
COMMENT 'customer_ka with program (the customer nation''s region); row filter by program, PII masked' AS
SELECT c.*, r.r_name AS program
FROM IDENTIFIER(:catalog || '.' || :schema || '.customer_ka') c
JOIN IDENTIFIER(:tpch || '.nation') n ON n.n_nationkey = c.c_nationkey
JOIN IDENTIFIER(:tpch || '.region') r ON r.r_regionkey = n.n_regionkey""")

sql("""CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :schema || '.secure_orders')
CLUSTER BY (program)
COMMENT 'TPC-H orders with program (the customer''s region); row filter by program' AS
SELECT o.*, r.r_name AS program
FROM IDENTIFIER(:tpch || '.orders') o
JOIN IDENTIFIER(:tpch || '.customer') c ON c.c_custkey = o.o_custkey
JOIN IDENTIFIER(:tpch || '.nation') n ON n.n_nationkey = c.c_nationkey
JOIN IDENTIFIER(:tpch || '.region') r ON r.r_regionkey = n.n_regionkey""")

sql("""CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :schema || '.secure_lineitem')
CLUSTER BY (program)
COMMENT 'TPC-H lineitem with program (its order''s customer''s region); row filter by program' AS
SELECT l.*, r.r_name AS program
FROM IDENTIFIER(:tpch || '.lineitem') l
JOIN IDENTIFIER(:tpch || '.orders') o ON o.o_orderkey = l.l_orderkey
JOIN IDENTIFIER(:tpch || '.customer') c ON c.c_custkey = o.o_custkey
JOIN IDENTIFIER(:tpch || '.nation') n ON n.n_nationkey = c.c_nationkey
JOIN IDENTIFIER(:tpch || '.region') r ON r.r_regionkey = n.n_regionkey""")
print("TPC-H copies made")

# COMMAND ----------

# The document copies, each filtered by doc_acl. The triples are copied only if notebook 06 made them.
for t in ("documents", "parsed_text", "chunks", "extracted", "extracted_a1", "triples_extracted"):
    if exists(t):
        sql("""CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :schema || '.secure_' || :t) AS
        SELECT * FROM IDENTIFIER(:catalog || '.' || :schema || '.' || :t)""", t=t)

# doc_fields: the resolved order and customer keys carry their target's program, denormalised, for the link masks.
sql("""CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :schema || '.secure_doc_fields')
COMMENT 'doc_fields; row filter can_see_doc; order_key and cust_key masked unless their program is visible' AS
SELECT f.*, ro.r_name AS order_program, rc.r_name AS cust_program
FROM IDENTIFIER(:catalog || '.' || :schema || '.doc_fields') f
LEFT JOIN IDENTIFIER(:tpch || '.orders') o ON o.o_orderkey = f.order_key
LEFT JOIN IDENTIFIER(:tpch || '.customer') oc ON oc.c_custkey = o.o_custkey
LEFT JOIN IDENTIFIER(:tpch || '.nation') onat ON onat.n_nationkey = oc.c_nationkey
LEFT JOIN IDENTIFIER(:tpch || '.region') ro ON ro.r_regionkey = onat.n_regionkey
LEFT JOIN IDENTIFIER(:tpch || '.customer') c ON c.c_custkey = f.cust_key
LEFT JOIN IDENTIFIER(:tpch || '.nation') cnat ON cnat.n_nationkey = c.c_nationkey
LEFT JOIN IDENTIFIER(:tpch || '.region') rc ON rc.r_regionkey = cnat.n_regionkey""")

sql("""CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :schema || '.secure_doc_lines')
COMMENT 'doc_lines with program (the line''s order''s region); row filter: document and order both visible' AS
SELECT d.*, r.r_name AS program
FROM IDENTIFIER(:catalog || '.' || :schema || '.doc_lines') d
LEFT JOIN IDENTIFIER(:tpch || '.orders') o ON o.o_orderkey = d.l_orderkey
LEFT JOIN IDENTIFIER(:tpch || '.customer') c ON c.c_custkey = o.o_custkey
LEFT JOIN IDENTIFIER(:tpch || '.nation') n ON n.n_nationkey = c.c_nationkey
LEFT JOIN IDENTIFIER(:tpch || '.region') r ON r.r_regionkey = n.n_regionkey""")
print("document copies made")

# COMMAND ----------

# Search, split in two: the public and the CUI documents' chunks, no policy on either. Merged, not replaced, so that
# each index's change feed sees only what changed.
for t, sensitivity in (("chunks_public", "public"), ("chunks_cui", "CUI")):
    sql("""CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :schema || '.' || :t)
      (chunk_id STRING, doc_id STRING, type STRING, chunk_no INT, text STRING)
    TBLPROPERTIES (delta.enableChangeDataFeed = true)""", t=t)
    sql("""MERGE INTO IDENTIFIER(:catalog || '.' || :schema || '.' || :t) t
    USING (SELECT c.* FROM IDENTIFIER(:catalog || '.' || :schema || '.chunks') c
           JOIN IDENTIFIER(:catalog || '.' || :schema || '.doc_acl') a ON a.doc_id = c.doc_id AND a.sensitivity = :sensitivity) s
    ON t.chunk_id = s.chunk_id
    WHEN MATCHED AND (t.text <> s.text OR t.doc_id <> s.doc_id OR t.type <> s.type OR t.chunk_no <> s.chunk_no) THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
    WHEN NOT MATCHED BY SOURCE THEN DELETE""", t=t, sensitivity=sensitivity)
    print(t, spark.table(f"{S}.{t}").count(), "chunks")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. The policies, set after every copy is made

# COMMAND ----------

for table, statements in SET_POLICIES.items():
    if exists(table):
        for statement in statements:
            sql(statement)
display(sql("""SELECT table_name, filter_name, target_columns FROM IDENTIFIER(:catalog || '.information_schema.row_filters')
WHERE table_schema = :schema ORDER BY table_name"""))
display(sql("""SELECT table_name, column_name, mask_name, using_columns FROM IDENTIFIER(:catalog || '.information_schema.column_masks')
WHERE table_schema = :schema ORDER BY table_name, column_name"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. The two indexes

# COMMAND ----------

import time
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.vectorsearch import (DeltaSyncVectorIndexSpecRequest, EmbeddingSourceColumn, PipelineType,
                                                  VectorIndexType)

w = WorkspaceClient()
ENDPOINT = dbutils.widgets.get("vs_endpoint")
INDEXES = {f"{S}.chunks_public_idx": "chunks_public", f"{S}.chunks_cui_idx": "chunks_cui"}
existing = [i.name for i in w.vector_search_indexes.list_indexes(endpoint_name=ENDPOINT)]
for index, table in INDEXES.items():
    if index not in existing:
        w.vector_search_indexes.create_index(
            name=index, endpoint_name=ENDPOINT, primary_key="chunk_id", index_type=VectorIndexType.DELTA_SYNC,
            delta_sync_index_spec=DeltaSyncVectorIndexSpecRequest(
                source_table=f"{S}.{table}", pipeline_type=PipelineType.TRIGGERED,
                embedding_source_columns=[EmbeddingSourceColumn(
                    name="text", embedding_model_endpoint_name=dbutils.widgets.get("embedding_endpoint"))]))
        print("creating", index)
    else:
        try:
            w.vector_search_indexes.sync_index(index_name=index)
        except Exception as e:  # a sync already running
            print(index, type(e).__name__, str(e)[:100])
        print("syncing", index)

started = time.time()
while True:
    state = {}
    for index, table in INDEXES.items():
        try:
            st = w.vector_search_indexes.get_index(index).status
            state[index] = (st.ready, st.indexed_row_count or 0, spark.table(f"{S}.{table}").count())
        except Exception:
            state[index] = (False, 0, -1)
    if all(ready and n == want for ready, n, want in state.values()):
        break
    assert time.time() - started < 2 * 3600, f"indexes not ready after 2 hours: {state}"
    print(time.strftime("%H:%M:%S"), {k.rsplit(".", 1)[1]: v[1:] for k, v in state.items()})
    time.sleep(30)
print({k: v[1] for k, v in state.items()}, "chunks indexed")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. The grants
# MAGIC
# MAGIC Each person needs USE CATALOG, USE SCHEMA, SELECT on the secured tables, `supplier_n`, `chunks_public` and its
# MAGIC index, and CAN USE on the SQL warehouse (a warehouse permission, not SQL). Only the CUI group gets SELECT on
# MAGIC `chunks_cui` and its index. `program_access` and `doc_acl` need no grant: a filter or mask runs with its owner's
# MAGIC rights. `vector_search` needs SELECT on the index and the Workspace access entitlement, nothing on the endpoint.
# MAGIC The PII group needs no grant of its own if its members are also in a program group. The statements are printed,
# MAGIC not run: run them in the SQL editor once the groups exist (a group must exist before it can be granted to).

# COMMAND ----------

groups = [r.group_name for r in sql("SELECT group_name FROM IDENTIFIER(:catalog || '.' || :schema || '.program_access') ORDER BY program").collect()] + [CUI]
tables = [t for t in SET_POLICIES if exists(t)] + ["supplier_n", "chunks_public", "chunks_public_idx"]
grants = []
for g in groups:
    grants += [f"GRANT USE CATALOG ON CATALOG `{CATALOG}` TO `{g}`", f"GRANT USE SCHEMA ON SCHEMA `{CATALOG}`.`{SCHEMA}` TO `{g}`"]
    grants += [f"GRANT SELECT ON TABLE `{CATALOG}`.`{SCHEMA}`.`{t}` TO `{g}`" for t in tables]
grants += [f"GRANT SELECT ON TABLE `{CATALOG}`.`{SCHEMA}`.`{t}` TO `{CUI}`" for t in ("chunks_cui", "chunks_cui_idx")]
print("\n".join(g + ";" for g in grants))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. The graph over the secured copies
# MAGIC
# MAGIC 07's mapping, its customers, orders, line items, documents and document lines read from the secured copies (part,
# MAGIC partsupp, supplier, nation and region stay open), with the two indexes as two search declarations, each on its own
# MAGIC label, so a query reads `chunks_cui` only when it names it.

# COMMAND ----------

import os, tempfile, warnings
from decimal import Decimal
import pandas as pd
import yaml
from databricks import sql as dbsql
from databricks.sdk.core import Config
from prograph import ProGraph
from prograph.config import load_config
try:  # a ProGraph that warns when SERVICE SILENT silences a search; this kit's wheel only logs it
    from prograph.warnings import SearchSilencedWarning
except ImportError:
    SearchSilencedWarning = None

cfg = Config()
conn = dbsql.connect(server_hostname=cfg.host.replace("https://", ""), http_path=f"/sql/1.0/warehouses/{WAREHOUSE}",
                     credentials_provider=lambda: cfg.authenticate)
data = yaml.safe_load(open(os.path.abspath("../src/kit/a1/a1_mapping.yaml")).read())
data["graph"]["name"] = "tpch_documents_a1_secure"
for source, table in (("customer", "secure_customer_ka"), ("orders", "secure_orders"), ("lineitem", "secure_lineitem"),
                      ("doc_fields", "secure_doc_fields"), ("doc_lines", "secure_doc_lines"),
                      ("chunk_public", "chunks_public"), ("chunk_cui", "chunks_cui")):
    data["sources"][source] = {"table": "${var.kit}." + table}
data["nodes"] += [
    {"label": "Chunk", "source": "chunk_public", "id_column": "chunk_id", "iri_template": "http://example.org/arvenholt/chunk/{chunk_id}",
     "class_iri": "http://example.org/arvenholt#Chunk", "keys": "trusted", "properties": {"text": "text", "chunk_no": "chunk_no"}},
    {"label": "CuiChunk", "source": "chunk_cui", "id_column": "chunk_id", "iri_template": "http://example.org/arvenholt/cui-chunk/{chunk_id}",
     "class_iri": "http://example.org/arvenholt#CuiChunk", "keys": "trusted", "properties": {"cui_text": "text", "cui_chunk_no": "chunk_no"}}]
data["relationships"] += [
    {"type": "PART_OF", "source": "chunk_public", "start_node": {"label": "Chunk", "column": "chunk_id"}, "end_node": {"label": "Document", "column": "doc_id"}},
    {"type": "CUI_PART_OF", "source": "chunk_cui", "start_node": {"label": "CuiChunk", "column": "chunk_id"}, "end_node": {"label": "Document", "column": "doc_id"}}]
data["search"] = [
    {"name": "chunk_vec", "label": "Chunk", "property": "text", "kind": "vector", "metric": "cosine", "dimensions": 1024, "key": "chunk_id",
     "index": {"databricks": {"access": "index", "ai_search": f"{S}.chunks_public_idx", "embeds_text": True, "normalized": True}}},
    {"name": "chunk_cui_vec", "label": "CuiChunk", "property": "cui_text", "kind": "vector", "metric": "cosine", "dimensions": 1024,
     "key": "chunk_id",
     "index": {"databricks": {"access": "index", "ai_search": f"{S}.chunks_cui_idx", "embeds_text": True, "normalized": True}}}]
path = tempfile.NamedTemporaryFile("w", suffix=".yaml", delete=False).name
open(path, "w").write(yaml.safe_dump(data, sort_keys=False))
engine = ProGraph(backend="databricks_sql", schema=load_config(path, variables={"tpch": TPCH, "kit": S}).to_schema(), connection=conn)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. The probe: what you see, against what you should
# MAGIC
# MAGIC What each kind of reader should see:
# MAGIC
# MAGIC | reader | groups | should see |
# MAGIC |---|---|---|
# MAGIC | a program reader | one program group | that program's customers, orders and lines, the public documents, links only into that program, masked PII |
# MAGIC | a CUI reader | a program group and the CUI group (and PII) | the same, plus every document, `chunks_cui` and its index, and unmasked PII with the PII group |
# MAGIC | an app | none | the public documents only: no customer, order or line, no link key; the CUI search refused |
# MAGIC | the owner | none (owns the tables) | as the app, plus `chunks_cui` and its index as their owner; the filters hold for the owner too |
# MAGIC
# MAGIC Each expected figure below is computed in plain SQL over the unfiltered sources, restricted to what you may see
# MAGIC (your memberships of the groups), and compared with what the secured tables and ProGraph return to you.

# COMMAND ----------

PROBE, CHECKS = {}, []


def check(name, ok, detail=""):
    CHECKS.append((name, bool(ok), str(detail)[:300]))
    print(("PASS  " if ok else "FAIL  ") + name + (f"  {detail}" if detail != "" else ""))


me = spark.sql("SELECT current_user() AS u").first()["u"]
member = {g: spark.sql("SELECT is_account_group_member(:g) AS m", args={"g": g}).first()["m"] for g in groups + [PII]}
programs = [r.program for r in sql("SELECT program, group_name FROM IDENTIFIER(:catalog || '.' || :schema || '.program_access')").collect()
            if member[r.group_name]]
cui, pii = member[CUI], member[PII]
owner = spark.sql("DESCRIBE TABLE EXTENDED IDENTIFIER(:catalog || '.' || :schema || '.chunks_cui')", args=A).where("col_name = 'Owner'").first()["data_type"]
reads_cui = cui or owner == me
print(f"you are {me}: programs {programs or 'none'}, CUI group {cui}, PII group {pii}, owner of chunks_cui {owner == me}")
P = {"programs": programs or ["-"], "cui_ok": cui}

# COMMAND ----------

# Plain SQL counts: each secured table as you see it, against the unfiltered source restricted by hand
VIS = "(SELECT doc_id FROM IDENTIFIER(:catalog || '.' || :schema || '.doc_acl') WHERE sensitivity = 'public' OR :cui_ok)"
PROG = """(SELECT c.c_custkey, r.r_name AS program FROM IDENTIFIER(:tpch || '.customer') c
           JOIN IDENTIFIER(:tpch || '.nation') n ON n.n_nationkey = c.c_nationkey JOIN IDENTIFIER(:tpch || '.region') r ON r.r_regionkey = n.n_regionkey)"""
expected = {
    "secure_customer_ka": f"SELECT count(*) FROM {PROG} p WHERE array_contains(:programs, p.program)",
    "secure_orders": f"SELECT count(*) FROM IDENTIFIER(:tpch || '.orders') o JOIN {PROG} p ON p.c_custkey = o.o_custkey WHERE array_contains(:programs, p.program)",
    "secure_documents": f"SELECT count(*) FROM {VIS}",
    "secure_chunks": f"SELECT count(*) FROM IDENTIFIER(:catalog || '.' || :schema || '.chunks') WHERE doc_id IN {VIS}",
    "secure_doc_fields": f"SELECT count(*) FROM IDENTIFIER(:catalog || '.' || :schema || '.doc_fields') WHERE doc_id IN {VIS}",
    "secure_doc_fields.order_key": f"""SELECT count(f.order_key) FROM IDENTIFIER(:catalog || '.' || :schema || '.doc_fields') f
        JOIN IDENTIFIER(:tpch || '.orders') o ON o.o_orderkey = f.order_key JOIN {PROG} p ON p.c_custkey = o.o_custkey
        WHERE f.doc_id IN {VIS} AND array_contains(:programs, p.program)""",
    "secure_doc_fields.cust_key": f"""SELECT count(f.cust_key) FROM IDENTIFIER(:catalog || '.' || :schema || '.doc_fields') f
        JOIN {PROG} p ON p.c_custkey = f.cust_key WHERE f.doc_id IN {VIS} AND array_contains(:programs, p.program)""",
    "secure_doc_lines": f"""SELECT count(*) FROM IDENTIFIER(:catalog || '.' || :schema || '.doc_lines') d
        LEFT JOIN IDENTIFIER(:tpch || '.orders') o ON o.o_orderkey = d.l_orderkey LEFT JOIN {PROG} p ON p.c_custkey = o.o_custkey
        WHERE d.doc_id IN {VIS} AND (d.l_orderkey IS NULL OR array_contains(:programs, p.program))""",
}
for t, q in expected.items():
    want = sql(q, **P).first()[0]
    table, _, col = t.partition(".")
    got = sql(f"SELECT count({col or '*'}) FROM IDENTIFIER(:catalog || '.' || :schema || '.' || :t)", t=table).first()[0]
    PROBE[t] = (got, want)
    check(f"count {t}", got == want, f"you see {got:,}, should see {want:,}")

# COMMAND ----------

# The masks
n, bal, masked = sql("""SELECT count(*), count(c_acctbal), count_if(c_phone LIKE 'XX-XXX-XXX-%')
FROM IDENTIFIER(:catalog || '.' || :schema || '.secure_customer_ka')""").first()
check("masks: c_acctbal and c_phone" + (" unmasked (PII group)" if pii else " masked"),
      (bal == n and masked == 0) if pii else (bal == 0 and masked == n), f"{n:,} customers, {bal:,} balances, {masked:,} masked phones")


def run(query):
    """(rows, the SearchSilencedWarning texts, the error or None)."""
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        try:
            out, error = engine.execute(query, language="sparql", return_type="list"), None
        except Exception as e:  # recorded by name
            out, error = [], f"{type(e).__name__}: {' '.join(str(e).split())[:300]}"
    silenced = [str(x.message)[:300] for x in caught if SearchSilencedWarning and issubclass(x.category, SearchSilencedWarning)]
    return out, silenced, error


plain = lambda v: v.get("value") if isinstance(v, dict) else v
key = lambda v: str(plain(v)).rsplit("/", 1)[-1]
PF = """PREFIX pgs: <https://w3id.org/prograph/search#>
PREFIX rdfh: <http://lod2.eu/schemas/rdfh#>
PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>
"""
out, _, error = run(PF + "SELECT (COUNT(?b) AS ?n) WHERE { ?c rdfh:c_acctbal ?b }")
got = int(key(out[0]["n"])) if out and error is None else error
check("masks through ProGraph: c_acctbal bound only for the PII group", got == (bal if pii else 0), f"COUNT(?b) = {got}")

# COMMAND ----------

# The strike question (08's), with the search over the public index, then the CUI index under SERVICE SILENT
QUESTION = """SELECT ?strike_doc ?customer (COUNT(DISTINCT ?order) AS ?orders) (COUNT(DISTINCT ?li) AS ?lines) WHERE {{
  {hits}
  ?d rdfh:event_type "strike" ; rdfh:aboutNation ?nat ; rdfh:event_start ?start ; rdfh:event_end ?end .
  ?li a rdfh:lineitem ; rdfh:lHasOrder ?order ; rdfh:lHasSupplier ?supp ; rdfh:l_shipdate ?sd ; rdfh:l_receiptdate ?rd ; rdfh:l_shipmode "SHIP" .
  ?order rdfh:oHasCustomer ?cust ; rdfh:o_orderdate ?od .
  ?cust rdfh:key_account true ; rdfh:cHasNation ?cn .
  ?supp rdfh:sHasNation ?sn .
  FILTER ((?cn = ?nat || ?sn = ?nat) && ?sd <= ?end && ?rd >= ?start && ?od >= "1994-07-01"^^xsd:date && ?od <= "1996-06-30"^^xsd:date)
  BIND (STRAFTER(STR(?d), "/doc/") AS ?strike_doc)
  BIND (STRAFTER(STR(?cust), "/customer/") AS ?customer)
}} GROUP BY ?strike_doc ?customer ORDER BY ?strike_doc ?customer"""
PUBLIC = PF + QUESTION.format(hits="""SERVICE <https://w3id.org/prograph/search> {
    [] pgs:index "chunk_vec" ; pgs:queryText "dock strike in Hamburg" ; pgs:candidateLimit 5 ; pgs:result ?chunk . }
  ?chunk rdfh:partOf ?d .""")
CUI_Q = PF + QUESTION.format(hits="""SERVICE SILENT <https://w3id.org/prograph/search> {
    [] pgs:index "chunk_cui_vec" ; pgs:queryText "dock strike in Hamburg" ; pgs:candidateLimit 5 ; pgs:result ?chunk . }
  ?chunk rdfh:cuiPartOf ?d .""")
CUI_HITS = PF + """SELECT ?chunk WHERE { SERVICE SILENT <https://w3id.org/prograph/search> {
    [] pgs:index "chunk_cui_vec" ; pgs:queryText "dock strike in Hamburg" ; pgs:candidateLimit 5 ; pgs:result ?chunk . } }"""

def programs_of(custkeys):
    if not custkeys:
        return set()
    rows = sql(f"SELECT DISTINCT p.program FROM {PROG} p WHERE array_contains(:keys, p.c_custkey)",
               keys=[int(k) for k in custkeys]).collect()
    return {r.program for r in rows}


out, silenced, error = run(PUBLIC)
rows = [(key(r["strike_doc"]), key(r["customer"])) for r in out]
seen = programs_of({c for _, c in rows})
PROBE["strike, public index"] = rows
check("strike question, public index: only your programs' customers", error is None and seen <= set(programs)
      and (bool(programs) or not rows),
      f"{len(rows)} rows, customers in {sorted(seen) or 'no program'}; error {error}")

out, silenced, error = run(CUI_Q)
rows = [(key(r["strike_doc"]), key(r["customer"])) for r in out if plain(r.get("strike_doc"))]
seen = programs_of({c for _, c in rows})
if reads_cui:
    check("strike question, CUI index: answers, only your programs' customers, documents you may read",
          error is None and not silenced and seen <= set(programs) and (cui or not rows), f"{len(rows)} rows, {sorted(seen)}")
else:
    check("strike question, CUI index: refused or silent, nothing returned", (silenced or error) and not rows,
          f"silenced {bool(silenced)}, error {(error or '')[:120]}")

out, silenced, error = run(CUI_HITS)
hits = [r for r in out if plain(r.get("chunk")) is not None]
if reads_cui:
    check("CUI search answers (you can read chunks_cui_idx)", error is None and len(hits) == 5, f"{len(hits)} hits")
else:
    check("CUI search refused or silent, no hit", (silenced or error) and not hits, f"silenced {bool(silenced)}, error {(error or '')[:120]}")

# COMMAND ----------

# Revenue by market segment through ProGraph, against plain SQL over TPC-H restricted to your programs
REVENUE = PF + """SELECT ?segment (SUM(?price * (1 - ?discount)) AS ?revenue) WHERE {
  ?li a rdfh:lineitem ; rdfh:lHasOrder ?order ; rdfh:l_lineextendedprice ?price ; rdfh:l_linediscount ?discount .
  ?order rdfh:oHasCustomer ?cust .
  ?cust rdfh:c_mktsegment ?segment .
} GROUP BY ?segment ORDER BY ?segment"""
out, _, error = run(REVENUE)
got = sorted((plain(r["segment"]), Decimal(str(plain(r["revenue"]))).quantize(Decimal("0.0001"))) for r in out) if error is None else error
want = sorted((r[0], Decimal(str(r[1])).quantize(Decimal("0.0001"))) for r in sql(f"""
SELECT c.c_mktsegment, sum(l.l_extendedprice * (1 - l.l_discount)) FROM IDENTIFIER(:tpch || '.lineitem') l
JOIN IDENTIFIER(:tpch || '.orders') o ON o.o_orderkey = l.l_orderkey JOIN IDENTIFIER(:tpch || '.customer') c ON c.c_custkey = o.o_custkey
JOIN {PROG} p ON p.c_custkey = c.c_custkey WHERE array_contains(:programs, p.program) GROUP BY 1""", **P).collect()) if programs else []
PROBE["revenue"] = got
check("revenue by segment: only your programs' lines", got == want, f"{len(want)} segments" if got == want else f"got {got}, want {want}")

# Every customer, order and line a document links to is in your programs (checked against TPC-H, which all may read)
for pred, kind in (("aboutCustomer", "customer"), ("aboutOrder", "order"), ("aboutLineitem", "line")):
    out, _, error = run(PF + f"SELECT DISTINCT ?t WHERE {{ ?d rdfh:{pred} ?t }}")
    keys = sorted({key(r["t"]) for r in out})
    if kind == "customer":
        found = programs_of(keys)
    else:
        orders = sorted({int(k.split("_")[0]) for k in keys})
        found = {r.program for r in sql(f"""SELECT DISTINCT p.program FROM IDENTIFIER(:tpch || '.orders') o JOIN {PROG} p ON p.c_custkey = o.o_custkey
                 WHERE array_contains(:keys, o.o_orderkey)""", keys=orders).collect()} if orders else set()
    check(f"links {pred}: every target in your programs", error is None and found <= set(programs), f"{len(keys)} targets in {sorted(found) or 'no program'}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check

# COMMAND ----------

display(pd.DataFrame(CHECKS, columns=["check", "passed", "detail"]))
bad = [c for c, ok, _ in CHECKS if not ok]
assert not bad, bad
print(f"{len(CHECKS)} of {len(CHECKS)} checks pass, as {me} (programs {programs or 'none'}, CUI {cui}, PII {pii})")
