# Databricks notebook source
# MAGIC %md
# MAGIC # _config: settings and shared helpers
# MAGIC
# MAGIC Every step notebook starts with `%run ./_config`. **Edit the settings in this notebook only.**
# MAGIC
# MAGIC **Compute.** Serverless notebooks with **Environment version 6 or later** (the FILE type needs it), or a cluster on
# MAGIC Databricks Runtime 18 LTS or later. A workspace admin must turn on the **File type** preview (Settings, Previews); it
# MAGIC can take a few minutes to take effect.

# COMMAND ----------

# ---- Where everything goes -----------------------------------------------------------------------------------------
CATALOG = ""          # required: the catalog to create the schema in
SCHEMA = "secure_docs"

# Upload the documents to /Volumes/<CATALOG>/<SCHEMA>/<LANDING>/files/ (any folder layout) and labels.csv to
# /Volumes/<CATALOG>/<SCHEMA>/<LANDING>/labels.csv. Only the people who load documents should be able to read LANDING.
LANDING = "landing"

# ---- Sensitivity levels --------------------------------------------------------------------------------------------
# Lowest first. Each level's files go in their own volume: a volume grant is the only control that protects a file's
# contents (a SQL function cannot hand out a file to someone without READ VOLUME on it). Keep this list short, one
# level per group of readers; finer rules (categories, programs, need-to-know) go in the functions further down.
LEVELS = [
    {"level": "public",        "rank": 0, "volume": "docs_public"},
    {"level": "cui_basic",     "rank": 1, "volume": "docs_cui_basic"},
    {"level": "cui_specified", "rank": 2, "volume": "docs_cui_specified"},
]

# ---- Who may read what ---------------------------------------------------------------------------------------------
# One row per group (or user): the highest level it may read, and the categories it may read ("*" for all). A document
# or chunk with categories is readable only by principals holding every one of them. This seeds the `clearance` table;
# after that, change the table itself, and the change applies on the next query.
CLEARANCE = [
    ("secure_docs_cui_basic",     "cui_basic",     []),
    ("secure_docs_cui_specified", "cui_specified", ["PRVCY", "PROPIN"]),
]
READERS_GROUP = "account users"   # may read public documents and query the public index
APPLY_GRANTS = False              # False: 04_security prints the GRANT statements; True: it runs them

# ---- Chunk labels --------------------------------------------------------------------------------------------------
# A chunk is labelled with its document's level and categories, raised (never lowered) by:
#   - the markings below, matched in the chunk's text, and
#   - an optional /Volumes/<CATALOG>/<SCHEMA>/<LANDING>/chunk_labels.csv with columns doc_id,chunk_no,level,categories
CHUNK_MARKINGS = [
    {"pattern": r"CUI//SP-PRVCY", "level": "cui_specified", "categories": ["PRVCY"]},
]
CHUNK_WORDS, CHUNK_OVERLAP = 300, 50

# ---- Search --------------------------------------------------------------------------------------------------------
# "sql": exact search in SQL, vector_cosine_similarity over every chunk the caller may read in `chunks` (the row filter
#        applies), blended with keyword matches. No index. Fastest on a Lakehouse RT warehouse; works on any SQL
#        warehouse or notebook compute. Measured on Lakehouse RT (Large): ~0.2 s execution over 1M chunks.
# "vector_search": one Vector Search index per level, holding only an opaque id and the vector; for where neither
#        Lakehouse RT nor a fast enough SQL warehouse is available.
SEARCH_BACKEND = "sql"
SEARCH_WAREHOUSE_ID = ""                # sql: the warehouse searches run on (Lakehouse RT is fastest); "" = this notebook's compute
KEYWORD_FUNCTION = "search_substring"   # sql: works on Lakehouse RT and SQL warehouses; "search_word" (whole words) is not on RT; "" = vector only
SEARCH_CANDIDATES = 40                  # sql: the best N by vector and by keyword go into the fusion
VS_ENDPOINT = "secure_docs_vs"          # vector_search only
EMBEDDING_ENDPOINT = "databricks-gte-large-en"   # pay-per-token; embeds the chunks (pipeline) and the questions (readers need CAN QUERY)
EMBEDDING_DIM = 1024

# ---- Field extraction (03_extract_fields) --------------------------------------------------------------------------
# The fields to extract from each document type (the `type` column of labels.csv). "*" applies to every other type.
FIELDS = {
    "*": ["document date", "document reference number", "organization names"],
    # The earlier ProGraph-Search kit's fields, by its 29 document types. Replace with your own types.
    "customer_po": ["purchase order number", "customer name", "number of order lines"],
    "order_ack": ["sales order number", "customer purchase order number", "customer name", "order date", "order total amount", "number of order lines", "customer number"],
    "invoice": ["invoice number", "sales order number", "invoice date", "due date", "total amount due", "customer name", "number of order lines", "customer number"],
    "credit_memo": ["credit memo number", "original invoice number", "RMA number", "total credit amount", "customer name", "number of credited lines", "customer number"],
    "asn": ["shipping notice number", "sales order number", "customer name", "ship date", "number of lines"],
    "bill_of_lading": ["bill of lading number", "vessel name", "port of loading", "port of discharge", "consignee company"],
    "packing_list": ["shipment reference", "gross weight in kg", "number of packages"],
    "delivery_receipt": ["received by", "date received", "customer name", "number of lines"],
    "return_authorisation": ["RMA number", "sales order number", "customer name", "date issued", "number of lines", "customer number"],
    "complaint_email": ['sales order number', 'sender name', "sender's company", 'date sent'],
    "call_log": ["sales order number", "customer company on the account", "supplier name", "date delivered", "account number"],
    "supplier_quote": ["quotation number", "supplier name", "quotation date", "valid until", "number of items"],
    "price_agreement": ["agreement number", "quotation number", "supplier name"],
    "replenishment_po": ["purchase order number", "agreement number", "supplier name", "order date", "order total amount", "number of items"],
    "supplier_invoice": ["invoice number", "buyer purchase order number", "total amount"],
    "goods_receipt_note": ["goods receipt number", "purchase order number", "date received"],
    "customer_statement": ["customer name", "statement date", "balance due", "customer number"],
    "dunning_letter": ["invoice number", "letter date", "days overdue", "account number"],
    "spec_sheet": ["product name", "list price", "size code"],
    "account_notes": ["customer name", "date of call", "orders in the last 12 months", "order value in the last 12 months", "account number"],
    "edi_856": ["shipment identification number", "sales order number", "purchase order number", "number of order lines", "customer number"],
    "edi_810": ["invoice number", "sales order number", "total amount", "number of order lines", "customer number"],
    "demand_letter": ["invoice number", "amount outstanding", "due date", "days overdue", "pay-by deadline", "customer name", "account number"],
    "breach_notice": ["agreement number", "supplier name", "cure deadline", "worst delay in days"],
    "arbitration_summary": ["file number", "amount claimed", "date notice served"],
    "news_item": ["date of the event", "company named", "event type", "country", "port or city",
                  "start date of the event", "expected end date"],
    "recall_notice": ["recall reference", "brand", "date of this document"],
    "trade_advisory": ["measure number", "effective date", "tariff heading", "country of origin", "material"],
    "insurance_claim": ["claim number", "bill of lading number", "amount claimed", "invoice value"],
}

# ---- Resolving facts to keys (03b_resolve_facts) ------------------------------------------------------------------
# Which extracted field gives which fact, by document type; the lowest priority number wins when several answer.
FACT_ROLES = [
    # (type, field, role, priority)
    ("news_item", "event type", "event_type", 1),
    ("news_item", "country", "country", 1),
    ("news_item", "port or city", "port", 1),
    ("news_item", "start date of the event", "event_start", 1),
    ("news_item", "date of the event", "event_start", 2),
    ("news_item", "expected end date", "event_end", 1),
    ("trade_advisory", "country of origin", "country", 1),
    ("trade_advisory", "effective date", "effective_date", 1),
    ("trade_advisory", "material", "material", 1),
    ("*", "document date", "doc_date", 9),
    # customers: the printed number (a TPC-H c_custkey), and the name the document uses for it
    *[(t, "customer number", "cust_no", 1) for t in ("order_ack", "invoice", "credit_memo", "return_authorisation",
                                                     "customer_statement", "edi_856", "edi_810")],
    *[(t, "account number", "cust_no", 1) for t in ("demand_letter", "dunning_letter", "call_log", "account_notes")],
    *[(t, "customer name", "cust_name", 1) for t in ("account_notes", "asn", "credit_memo", "customer_po",
                                                     "customer_statement", "delivery_receipt", "demand_letter",
                                                     "dunning_letter", "invoice", "order_ack", "return_authorisation")],
    ("bill_of_lading", "consignee company", "cust_name", 1),
    ("call_log", "customer company on the account", "cust_name", 1),
    ("complaint_email", "sender's company", "cust_name", 1),
]
EVENT_TYPES = ["strike", "lockout", "port closure", "blockade", "storm", "typhoon", "hurricane", "flood", "fire",
               "earthquake", "embargo", "sanction", "recall"]   # an extracted event type is resolved to the first it contains
TYPE_EVENT = {"recall_notice": "recall", "trade_advisory": "import licence measure"}   # types that are an event themselves
NATION_TABLE = "samples.tpch_sf100.nation"   # countries resolve to its n_nationkey by n_name
COUNTRY_ALIASES = {"USA": "UNITED STATES", "US": "UNITED STATES", "U.S.": "UNITED STATES", "UNITED STATES OF AMERICA": "UNITED STATES",
                   "UK": "UNITED KINGDOM", "U.K.": "UNITED KINGDOM", "GREAT BRITAIN": "UNITED KINGDOM", "BRITAIN": "UNITED KINGDOM",
                   "ENGLAND": "UNITED KINGDOM", "RUSSIAN FEDERATION": "RUSSIA", "PRC": "CHINA", "THE NETHERLANDS": "NETHERLANDS"}

# ---- Search, then the graph (06_search_and_graph) -------------------------------------------------------------------
PROGRAPH_WHEELS = ""                  # volume folder holding the ProGraph wheels; "" = /Volumes/<CATALOG>/<SCHEMA>/wheels
PROGRAPH_VERSION = "1.4.4+g675a293"   # the version tested with this kit
FAKER_VERSION = "40.63.0"             # builds the earlier kit's company names (_wordlists); must be this version
TPCH_SCHEMA = "samples.tpch_sf100"    # TPC-H, read only
GRAPH_KIT_SCHEMA = ""                 # optional: the earlier kit's schema, to use its customer_ka and supplier_n; ""
                                      # = 06 builds them from TPC-H (see KEY_ACCOUNTS)
KEY_ACCOUNTS = "rule"                 # "rule": the earlier kit's 300 key accounts, rebuilt from TPC-H by its rule (the
                                      # same list); "documents": the customers whose numbers the documents print
GRAPH_WAREHOUSE_ID = ""               # a serverless or Pro SQL warehouse for the graph's SQL (not Lakehouse RT: the
                                      # SQL connector ProGraph uses speaks Thrift, which RT does not accept)

# ---- File types ----------------------------------------------------------------------------------------------------
PARSE_EXT = ["pdf", "docx", "doc", "pptx", "ppt", "png", "jpg", "jpeg"]           # read with ai_parse_document
TEXT_EXT = ["txt", "md", "csv", "json", "xml", "eml", "x12", "edi", "html", "htm"]  # read as UTF-8 text

# COMMAND ----------

# ---- Derived names and helpers (no settings below) ----------------------------------------------------------------
import json, re, time

assert CATALOG and SCHEMA, "Set CATALOG (and SCHEMA) in _config"
S = f"{CATALOG}.{SCHEMA}"
VOL = {l["level"]: f"/Volumes/{CATALOG}/{SCHEMA}/{l['volume']}" for l in LEVELS}
RANK = {l["level"]: l["rank"] for l in LEVELS}
LANDING_DIR = f"/Volumes/{CATALOG}/{SCHEMA}/{LANDING}"
ME = spark.sql("SELECT current_user()").first()[0]


def q(sql, **args):
    """spark.sql with named parameters."""
    return spark.sql(sql, args=args or None)


def idx_table(level):
    return f"{S}.chunks_{level}"


def idx_name(level):
    return f"{S}.chunks_{level}_idx"


def sql_str(s):
    return "'" + s.replace("\\", "\\\\").replace("'", "\\'") + "'"


def sql_arr(xs):
    return "array(" + ", ".join(sql_str(x) for x in xs) + ")" if xs else "CAST(array() AS ARRAY<STRING>)"


def parse_categories(s):
    """'PRVCY; propin' -> ['PROPIN', 'PRVCY']"""
    return sorted({c.strip().upper() for c in re.split(r"[;,|]", s or "") if c.strip()})


# COMMAND ----------

def copy_files(pairs_sql, if_exists="skip"):
    """Copies files. `pairs_sql` is a SELECT returning `src` and `dst` (full /Volumes paths).

    From Databricks Runtime 19.18, copy_file runs only in a statement that stores its result (INSERT, UPDATE or
    MERGE), so each copy's FILE value is stored in `_file_copies`, a pipeline-only log. Returns the number copied."""
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {S}._file_copies (src STRING, dst STRING, f FILE EXTERNAL, at TIMESTAMP)
                  COMMENT 'Pipeline only: every copy_file the kit ran'""")
    r = spark.sql(f"""INSERT INTO {S}._file_copies
        SELECT src, dst, copy_file(to_file(src), destination => dst, if_file_exists => {sql_str(if_exists)}), current_timestamp()
        FROM ({pairs_sql})""").first()
    return int(r["num_inserted_rows"]) if r is not None and "num_inserted_rows" in r.asDict() else None


def doc_tables():
    """The tables that carry a document's level and categories: row-filtered by 04, relabelled by 05."""
    return ["doc_files", "parsed_text", "chunks", "doc_fields"] + (
        ["doc_facts"] if spark.catalog.tableExists(f"{S}.doc_facts") else [])


def build_chunks(doc_ids=None):
    """Chunks every document in parsed_text (or just doc_ids) into `chunks`, labelled; then refreshes chunks_<level>.

    MERGE, not replace, so the indexes' change feeds carry only what changed."""
    where = "" if doc_ids is None else "WHERE p.doc_id IN (" + ", ".join(sql_str(d) for d in doc_ids) + ")"
    step = CHUNK_WORDS - CHUNK_OVERLAP
    bad_marks = [m for m in CHUNK_MARKINGS if m["level"] not in RANK]
    assert not bad_marks, f"CHUNK_MARKINGS with a level not in LEVELS: {bad_marks}"
    # Every matching marking counts: the highest level, and all their categories (not just the first match).
    mark_rank = "greatest(" + ", ".join(["0"] + [f"CASE WHEN text RLIKE {sql_str(m['pattern'])} THEN {RANK[m['level']]} ELSE 0 END"
                                                 for m in CHUNK_MARKINGS]) + ")"
    mark_cats = "concat(" + ", ".join(["CAST(array() AS ARRAY<STRING>)"] + [
        f"CASE WHEN text RLIKE {sql_str(m['pattern'])} THEN {sql_arr(m['categories'])} ELSE CAST(array() AS ARRAY<STRING>) END"
        for m in CHUNK_MARKINGS]) + ")"
    rank_to_level = "CASE " + " ".join(f"WHEN {{r}} = {l['rank']} THEN '{l['level']}'" for l in LEVELS) + " END"
    level_rank = "CASE " + " ".join(f"WHEN {{c}} = '{l['level']}' THEN {l['rank']}" for l in LEVELS) + " END"
    has_csv = bool(dbutils.fs.ls(LANDING_DIR) and [f for f in dbutils.fs.ls(LANDING_DIR) if f.name == "chunk_labels.csv"])
    spark.sql(f"""CREATE OR REPLACE TEMPORARY VIEW chunk_label_csv AS
      SELECT trim(doc_id) AS doc_id, CAST(trim(chunk_no) AS INT) AS chunk_no, lower(trim(level)) AS level, categories,
             chunk_no AS chunk_no_raw FROM
      {f"read_files('{LANDING_DIR}/chunk_labels.csv', format => 'csv', header => true, schema => 'doc_id STRING, chunk_no STRING, level STRING, categories STRING')"
       if has_csv else "VALUES (CAST(NULL AS STRING), CAST(NULL AS STRING), CAST(NULL AS STRING), CAST(NULL AS STRING)) AS t(doc_id, chunk_no, level, categories) WHERE false"}""")
    # A chunk label that names no known level must stop the run: ignoring it would leave the chunk at a lower level.
    bad = [f"{r.doc_id},{r.chunk_no_raw}: level {r.level!r}" for r in spark.sql(
        "SELECT * FROM chunk_label_csv WHERE level IS NULL OR level NOT IN (" + ", ".join(sql_str(l) for l in RANK)
        + ") OR chunk_no IS NULL OR doc_id IS NULL OR doc_id = ''").collect()]
    assert not bad, "chunk_labels.csv rows with an unknown level, or no doc_id or chunk_no:\n  " + "\n  ".join(bad[:50])
    spark.sql(rf"""
    CREATE OR REPLACE TEMPORARY VIEW new_chunks AS
    WITH w AS (
      SELECT p.doc_id, d.type, d.level, d.categories, split(trim(regexp_replace(p.text, '\\s+', ' ')), ' ') AS words
      FROM {S}.parsed_text p JOIN {S}.doc_files d USING (doc_id) {where}),
    c AS (
      SELECT doc_id, type, level, categories, i AS chunk_no, array_join(slice(words, i * {step} + 1, {CHUNK_WORDS}), ' ') AS text
      FROM w LATERAL VIEW explode(sequence(0, greatest(CAST(ceil((size(words) - {CHUNK_OVERLAP}) / {step}.0) AS INT), 1) - 1)) s AS i),
    m AS (
      SELECT c.*, {mark_rank} AS mark_rank, {mark_cats} AS mark_cats,
             {level_rank.format(c='x.level')} AS csv_rank,
             transform(split(coalesce(x.categories, ''), '[;,|]'), t -> upper(trim(t))) AS csv_cats
      FROM c LEFT JOIN chunk_label_csv x ON x.doc_id = c.doc_id AND x.chunk_no = c.chunk_no)
    SELECT concat(doc_id, '#', CAST(chunk_no AS STRING)) AS chunk_id, doc_id, type, chunk_no, text,
           {rank_to_level.format(r="greatest(" + level_rank.format(c='level') + ", mark_rank, coalesce(csv_rank, 0))")} AS level,
           array_sort(array_distinct(filter(concat(categories, mark_cats, csv_cats), t -> t <> ''))) AS categories,
           level AS doc_level
    FROM m""")
    n_null = spark.sql("SELECT count(*) FROM new_chunks WHERE level IS NULL").first()[0]
    assert n_null == 0, f"{n_null} chunks have no level: a document's level is not in LEVELS"
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {S}.chunks (chunk_id STRING, doc_id STRING, type STRING, chunk_no INT, text STRING,
                  level STRING, categories ARRAY<STRING>, doc_level STRING, vec_id STRING, embedding ARRAY<FLOAT>)""")
    # Staged once, so each changed chunk is embedded once (a MERGE may read its source more than once). Text that did
    # not change keeps its embedding.
    spark.sql(f"""CREATE OR REPLACE TABLE {S}._chunk_stage AS
    SELECT n.*, sha2(n.chunk_id, 256) AS vec_id,
           CASE WHEN o.text <=> n.text AND o.embedding IS NOT NULL THEN o.embedding
                ELSE CAST(ai_query({sql_str(EMBEDDING_ENDPOINT)}, n.text) AS ARRAY<FLOAT>) END AS embedding
    FROM new_chunks n LEFT JOIN {S}.chunks o USING (chunk_id)""")
    scope = "" if doc_ids is None else "AND t.doc_id IN (" + ", ".join(sql_str(d) for d in doc_ids) + ")"
    spark.sql(f"""
    MERGE INTO {S}.chunks t USING {S}._chunk_stage s ON t.chunk_id = s.chunk_id
    WHEN MATCHED AND (t.text <> s.text OR t.level <> s.level OR t.categories <> s.categories OR t.type <> s.type
                      OR t.doc_level <> s.doc_level OR t.embedding IS NULL) THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
    WHEN NOT MATCHED BY SOURCE {scope} THEN DELETE""")
    spark.sql(f"DROP TABLE {S}._chunk_stage")
    # vector_search: one table per level feeds that level's index, and holds only an opaque id and the vector: no text,
    # no doc_id. A search returns ids; the text comes only from `chunks`, through its row filter.
    for l in (LEVELS if SEARCH_BACKEND == "vector_search" else []):
        spark.sql(f"""CREATE TABLE IF NOT EXISTS {idx_table(l['level'])} (vec_id STRING, embedding ARRAY<FLOAT>)
                      TBLPROPERTIES (delta.enableChangeDataFeed = true)""")
        spark.sql(f"""
        MERGE INTO {idx_table(l['level'])} t
        USING (SELECT vec_id, embedding FROM {S}.chunks WHERE level = '{l['level']}') s ON t.vec_id = s.vec_id
        WHEN MATCHED AND t.embedding <> s.embedding THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        WHEN NOT MATCHED BY SOURCE THEN DELETE""")
    return spark.sql(f"SELECT level, count(DISTINCT doc_id) AS docs, count(*) AS chunks FROM {S}.chunks GROUP BY level ORDER BY level")


# COMMAND ----------

def vs_client():
    from databricks.sdk import WorkspaceClient
    return WorkspaceClient()


def sync_indexes(wait=True):
    """vector_search: creates the endpoint and one index per level if missing; otherwise syncs them, and waits until each
    holds its table. The sql backend has no index: nothing to do."""
    if SEARCH_BACKEND != "vector_search":
        print(f"SEARCH_BACKEND = {SEARCH_BACKEND!r}: no index to sync (search reads `chunks` directly)")
        return
    from databricks.sdk.service.vectorsearch import (DeltaSyncVectorIndexSpecRequest, EmbeddingVectorColumn,
                                                      EndpointType, PipelineType, VectorIndexType)
    w = vs_client()
    if VS_ENDPOINT not in [e.name for e in w.vector_search_endpoints.list_endpoints()]:
        print("creating the endpoint", VS_ENDPOINT, "(takes several minutes)")
        w.vector_search_endpoints.create_endpoint_and_wait(name=VS_ENDPOINT, endpoint_type=EndpointType.STANDARD)
    existing = [i.name for i in w.vector_search_indexes.list_indexes(endpoint_name=VS_ENDPOINT)]
    for l in LEVELS:
        name = idx_name(l["level"])
        if name not in existing:
            print("creating", name)
            w.vector_search_indexes.create_index(
                name=name, endpoint_name=VS_ENDPOINT, primary_key="vec_id", index_type=VectorIndexType.DELTA_SYNC,
                delta_sync_index_spec=DeltaSyncVectorIndexSpecRequest(
                    source_table=idx_table(l["level"]), pipeline_type=PipelineType.TRIGGERED, columns_to_sync=["vec_id"],
                    embedding_vector_columns=[EmbeddingVectorColumn(name="embedding", embedding_dimension=EMBEDDING_DIM)]))
        else:
            for _ in range(60):
                try:
                    w.vector_search_indexes.sync_index(index_name=name)
                    break
                except Exception as e:
                    if "not ready" in str(e).lower() or "in progress" in str(e).lower() or "already" in str(e).lower():
                        time.sleep(20)
                        continue
                    raise
            print("syncing", name)
    if not wait:
        return
    for l in LEVELS:
        name, want = idx_name(l["level"]), spark.table(idx_table(l["level"])).count()
        started = time.time()
        while True:
            try:
                st = w.vector_search_indexes.get_index(name).status
                ok = st.ready and (st.indexed_row_count or 0) == want
            except Exception as e:
                st, ok = None, False
            if ok:
                print(f"{name}: {want} chunks indexed")
                break
            if time.time() - started > 3600:
                raise TimeoutError(f"{name} not in sync after an hour: {st and st.message}")
            time.sleep(20)


# COMMAND ----------

def embed_query(query):
    """The question's vector, from the pay-per-token embedding endpoint (Lakehouse RT cannot call ai_query)."""
    return [float(x) for x in vs_client().serving_endpoints.query(name=EMBEDDING_ENDPOINT, input=query).data[0].embedding]


_STOP = set("a an and are as at be by for from has have in is it of on or that the this to was were what when where which who why with how".split())


def search_sql(query, vec, k=5):
    """The sql backend's statement: exact vector ranking plus keyword ranking over `chunks`, fused by reciprocal rank.
    Plain SQL, so an app can send the same statement (as the reader) to Lakehouse RT or any SQL warehouse."""
    lit = "ARRAY(" + ", ".join(f"{x:.6f}F" for x in vec) + ")"
    n = int(SEARCH_CANDIDATES)
    terms = [t for t in dict.fromkeys(re.findall(r"[A-Za-z0-9][A-Za-z0-9\-']+", query.lower())) if len(t) > 2 and t not in _STOP]
    kw = ""
    if KEYWORD_FUNCTION and terms:
        hits = " + ".join(f"CAST({KEYWORD_FUNCTION}(text, {sql_str(t)}) AS INT)" for t in terms)
        kw = f""",
k AS (SELECT chunk_id, row_number() OVER (ORDER BY hits DESC, chunk_id) AS r
      FROM (SELECT chunk_id, {hits} AS hits FROM {S}.chunks) WHERE hits > 0)"""
    ranks = "SELECT chunk_id, r FROM v WHERE r <= {n}".format(n=n) + (f" UNION ALL SELECT chunk_id, r FROM k WHERE r <= {n}" if kw else "")
    return f"""WITH v AS (SELECT chunk_id, sim, row_number() OVER (ORDER BY sim DESC) AS r
           FROM (SELECT chunk_id, vector_cosine_similarity(embedding, {lit}) AS sim FROM {S}.chunks)){kw},
f AS (SELECT chunk_id, sum(1.0 / (60 + r)) AS score FROM ({ranks}) GROUP BY chunk_id)
SELECT c.chunk_id, c.doc_id, c.level, round(f.score, 5) AS score, round(v.sim, 4) AS similarity, c.text
FROM f JOIN {S}.chunks c USING (chunk_id) JOIN v USING (chunk_id)
ORDER BY f.score DESC LIMIT {int(k)}"""


def _run_on_warehouse(sql):
    from databricks.sdk.service.sql import Disposition, Format
    import pandas as pd
    r = vs_client().statement_execution.execute_statement(warehouse_id=SEARCH_WAREHOUSE_ID, statement=sql, wait_timeout="50s",
                                                          format=Format.JSON_ARRAY, disposition=Disposition.INLINE)
    if r.status.state.value != "SUCCEEDED":
        raise RuntimeError(r.status.error.message if r.status.error else r.status.state)
    cols = [c.name for c in r.manifest.schema.columns]
    return pd.DataFrame((r.result.data_array or []) if r.result else [], columns=cols)


def secure_search(query, k=5):
    """Returns (hits as a pandas DataFrame, a note). Every hit has passed the caller's row filter on `chunks`.

    sql: one statement over `chunks` (see search_sql), on SEARCH_WAREHOUSE_ID or this notebook's compute.
    vector_search: each level's index the caller may query returns opaque ids; their text comes from `chunks`."""
    import pandas as pd
    t0 = time.time()
    vec = embed_query(query)
    t1 = time.time()
    if SEARCH_BACKEND == "sql":
        sql = search_sql(query, vec, k)
        out = _run_on_warehouse(sql) if SEARCH_WAREHOUSE_ID else spark.sql(sql).toPandas()
        where = f"warehouse {SEARCH_WAREHOUSE_ID}" if SEARCH_WAREHOUSE_ID else "notebook compute"
        return out, f"sql on {where}: embed {1000 * (t1 - t0):.0f} ms, search {1000 * (time.time() - t1):.0f} ms"
    w, hits, skipped = vs_client(), [], []
    for l in LEVELS:
        try:
            r = w.vector_search_indexes.query_index(index_name=idx_name(l["level"]), columns=["vec_id"],
                                                    query_vector=vec, num_results=4 * k)
            hits += [(row[0], float(row[-1])) for row in (r.result.data_array or [])]
        except Exception:  # no SELECT on this level's index
            skipped.append(l["level"])
    note = f"vector_search: embed {1000 * (t1 - t0):.0f} ms; levels not searchable: {skipped or 'none'}"
    if not hits:
        return pd.DataFrame(columns=["chunk_id", "doc_id", "level", "score", "text"]), note
    spark.createDataFrame(hits, "vec_id STRING, score DOUBLE").createOrReplaceTempView("hits")
    out = spark.sql(f"""SELECT c.chunk_id, c.doc_id, c.level, h.score, c.text
                        FROM hits h JOIN {S}.chunks c USING (vec_id) ORDER BY h.score DESC LIMIT {int(k)}""").toPandas()
    return out, note


# COMMAND ----------

print(f"config: {S} | levels {[l['level'] for l in LEVELS]} | landing {LANDING_DIR} | running as {ME}")
