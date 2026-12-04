# Databricks notebook source
# MAGIC %md
# MAGIC # 08 Search finds, the graph completes
# MAGIC
# MAGIC **What it does.** Puts search and the graph together on the dock-strike question: *which key-account orders were
# MAGIC exposed to the dock strike in Hamburg?* No article says. The search finds the articles; the graph reads the facts
# MAGIC extracted from them (event type, port, nation, dates) and joins them to TPC-H.
# MAGIC
# MAGIC 1. **Search first, then the graph:** a Vector Search over the chunks, its hits passed into one graph query.
# MAGIC 2. **Search inside the query:** the search is a `SERVICE` block of the SPARQL query, and the whole question
# MAGIC    compiles to one SQL statement that calls `vector_search`. It gives the same answer as 1.
# MAGIC 3. **The question answered exactly:** the graph narrows what the search found to the strikes at Hamburg.
# MAGIC 4. **Hybrid search:** the same index, nearest neighbours fused with full-text matches.
# MAGIC 5. **The graph narrows the search:** the graph gives a set of customers, and the search runs over their documents.
# MAGIC 6. **The limit of top-k search** on a question that needs many documents.
# MAGIC 7. **BM25 on Lakebase** (only if a Lakebase endpoint is given): keyword search, its hits into the same graph query.
# MAGIC
# MAGIC **Reads.** The tables 07 reads, `chunks`, and the Vector Search index notebook 03 built. Section 7 also reads a
# MAGIC Lakebase database.
# MAGIC
# MAGIC **Writes.** Nothing in the schema. Section 7, only if a Lakebase endpoint is given, makes a schema named after this
# MAGIC kit's schema in that Lakebase database, with a `chunks` table and its BM25 index.
# MAGIC
# MAGIC **Costs.** No model calls but the embedding of each search phrase. A few minutes of the SQL warehouse. Search
# MAGIC inside the query needs a serverless (or pro) SQL warehouse: Lakehouse RT has no `vector_search`.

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

import json, os, sys, tempfile, time, warnings
import pandas as pd
import yaml
from databricks import sql as dbsql
from databricks.sdk.core import Config
from databricks.vector_search.client import VectorSearchClient
from prograph import ProGraph
from prograph.config import load_config

warnings.simplefilter("ignore")
pd.set_option("display.max_colwidth", 120)
dbutils.widgets.text("catalog", "main", "catalog")
dbutils.widgets.text("schema", "prograph_search", "schema")
dbutils.widgets.text("volume", "kit", "volume")
dbutils.widgets.text("tpch", "samples.tpch_sf100", "TPC-H SF100 schema")
dbutils.widgets.text("warehouse_id", "", "serverless SQL warehouse id")
dbutils.widgets.text("vs_endpoint", "prograph_search_vs", "Vector Search endpoint")
dbutils.widgets.text("vs_index", "", "Vector Search index (empty: <catalog>.<schema>.doc_chunks_idx)")
dbutils.widgets.text("lakebase_endpoint", "", "Lakebase endpoint for BM25 (empty: skip)")
dbutils.widgets.text("lakebase_host", "", "Lakebase host for BM25")
dbutils.widgets.text("lakebase_database", "databricks_postgres", "Lakebase database for BM25")

CATALOG, SCHEMA = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
KIT, TPCH, WAREHOUSE = f"{CATALOG}.{SCHEMA}", dbutils.widgets.get("tpch"), dbutils.widgets.get("warehouse_id")
A = {"catalog": CATALOG, "schema": SCHEMA}
assert WAREHOUSE, "set the warehouse_id widget"
VS_ENDPOINT, INDEX = dbutils.widgets.get("vs_endpoint"), dbutils.widgets.get("vs_index") or f"{KIT}.doc_chunks_idx"
FILES = os.path.abspath("../src/kit")  # the kit's mapping and helpers, beside notebooks/

cfg = Config()
conn = dbsql.connect(server_hostname=cfg.host.replace("https://", ""), http_path=f"/sql/1.0/warehouses/{WAREHOUSE}",
                     credentials_provider=lambda: cfg.authenticate)
index = VectorSearchClient(disable_notice=True).get_index(VS_ENDPOINT, INDEX)

# The A1 mapping (07's graph), plus the chunks, their document, and two search declarations over the index
data = yaml.safe_load(open(f"{FILES}/a1/a1_mapping.yaml").read())
data.setdefault("sources", {})["chunk"] = {"table": "${var.kit}.chunks"}
data["nodes"].append({"label": "Chunk", "source": "chunk", "id_column": "chunk_id",
                      "iri_template": "http://example.org/arvenholt/chunk/{chunk_id}",
                      "class_iri": "http://example.org/arvenholt#Chunk", "keys": "trusted",
                      "properties": {"text": "text", "chunk_no": "chunk_no"}})
data["relationships"].append({"type": "PART_OF", "source": "chunk", "start_node": {"label": "Chunk", "column": "chunk_id"},
                              "end_node": {"label": "Document", "column": "doc_id"}})
data["search"] = [{"name": "chunk_vec", "label": "Chunk", "property": "text", "kind": "vector", "metric": "cosine",
                   "dimensions": 1024, "key": "chunk_id",
                   "index": {"databricks": {"access": "index", "ai_search": INDEX, "embeds_text": True, "normalized": True}}},
                  # The same index searched as hybrid: its nearest neighbours fused with its full-text matches
                  {"name": "chunk_hybrid", "label": "Chunk", "property": "text", "kind": "vector", "metric": "cosine",
                   "dimensions": 1024, "key": "chunk_id",
                   "index": {"databricks": {"access": "index", "ai_search": INDEX, "embeds_text": True, "normalized": True,
                                            "query_type": "hybrid"}}}]
path = tempfile.NamedTemporaryFile("w", suffix=".yaml", delete=False).name
open(path, "w").write(yaml.safe_dump(data, sort_keys=False))
engine = ProGraph(backend="databricks_sql", schema=load_config(path, variables={"tpch": TPCH, "kit": KIT}).to_schema(),
                  connection=conn)
print("search declarations in the mapping:")
print(yaml.safe_dump({"search": data["search"]}, sort_keys=False))

P = """PREFIX pgs: <https://w3id.org/prograph/search#>
PREFIX rdfh: <http://lod2.eu/schemas/rdfh#>
PREFIX a: <http://example.org/arvenholt#>
PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>
"""
PHRASE = "dock strike in Hamburg"
CHECKS = {}
plain = lambda x: x.get("value") if isinstance(x, dict) else x


def key(v):
    return str(plain(v)).rsplit("/", 1)[-1]


def as_rows(rows):
    return sorted((key(r["strike_doc"]), key(r["customer"]), key(r["orders"]), key(r["lines"]),
                   tuple(sorted(key(r["other_docs"]).split() if r["other_docs"] else []))) for r in rows)


# The strike question. {hits} is where the documents come from: VALUES (search first) or a SERVICE block (inside).
QUESTION = """SELECT ?strike_doc ?customer (COUNT(DISTINCT ?order) AS ?orders) (COUNT(DISTINCT ?li) AS ?lines)
       (GROUP_CONCAT(DISTINCT ?other_id; separator=" ") AS ?other_docs) WHERE {{
  {hits}
  ?d rdfh:event_type "strike" ; rdfh:aboutNation ?nat ; rdfh:event_start ?start ; rdfh:event_end ?end .
  ?li a rdfh:lineitem ; rdfh:lHasOrder ?order ; rdfh:lHasSupplier ?supp ; rdfh:l_shipdate ?sd ; rdfh:l_receiptdate ?rd ; rdfh:l_shipmode "SHIP" .
  ?order rdfh:oHasCustomer ?cust ; rdfh:o_orderdate ?od .
  ?cust rdfh:key_account true ; rdfh:cHasNation ?cn .
  ?supp rdfh:sHasNation ?sn .
  FILTER ((?cn = ?nat || ?sn = ?nat) && ?sd <= ?end && ?rd >= ?start && ?od >= "1994-07-01"^^xsd:date && ?od <= "1996-06-30"^^xsd:date)
  OPTIONAL {{ ?other rdfh:aboutCustomer ?cust BIND (STRAFTER(STR(?other), "/doc/") AS ?other_id) }}
  BIND (STRAFTER(STR(?d), "/doc/") AS ?strike_doc)
  BIND (STRAFTER(STR(?cust), "/customer/") AS ?customer)
}} GROUP BY ?strike_doc ?customer ORDER BY ?strike_doc ?customer"""


def values_form(doc_ids):
    return P + QUESTION.format(hits="VALUES ?d { " + " ".join(f"<http://example.org/arvenholt/doc/{d}>" for d in doc_ids) + " }")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Search first, then the graph
# MAGIC
# MAGIC The search system stays as it is. Any search that returns document ids plugs in the same way: hits in, graph out.

# COMMAND ----------

res = index.similarity_search(query_text=PHRASE, columns=["doc_id", "type"], num_results=5)
hits = [(d, t, round(score, 3)) for d, t, score in res["result"]["data_array"]]
display(pd.DataFrame(hits, columns=["doc_id", "type", "score"]))
hit_ids = list(dict.fromkeys(d for d, _, _ in hits))
print("the documents of the top 5 chunks:", hit_ids)

# COMMAND ----------

# The hits into one graph query: for each strike among them, the key-account customers with sea-freight lines in
# transit while it lasts (their orders and lines), and every other document about those customers
VALUES_FORM = values_form(hit_ids)
print(VALUES_FORM)
t = time.time(); first = as_rows(engine.execute(VALUES_FORM, language="sparql", return_type="list")); took = round(time.time() - t, 1)
print(f"SPARQL: {len(first)} rows in {took} s")
display(pd.DataFrame([(r[0], r[1], r[2], r[3], len(r[4]), ", ".join(r[4][:6]) + (" ..." if len(r[4]) > 6 else "")) for r in first],
                     columns=["strike document", "customer", "orders", "lines", "other documents", "first of them"]))

# COMMAND ----------

# The same question in Cypher, the hits as a list
ids = ", ".join(f"'{d}'" for d in hit_ids)
CYPHER = f"""MATCH (d:Document)-[:ABOUT_NATION]->(nat:Nation)
WHERE d.doc_id IN [{ids}] AND d.event_type = 'strike'
MATCH (li:Lineitem)-[:L_HAS_ORDER]->(o:Orders)-[:O_HAS_CUSTOMER]->(c:Customer {{key_account: true}})-[:C_HAS_NATION]->(cn:Nation)
MATCH (li)-[:L_HAS_SUPPLIER]->(:Supplier)-[:S_HAS_NATION]->(sn:Nation)
WHERE li.l_shipmode = 'SHIP' AND (cn.n_nationkey = nat.n_nationkey OR sn.n_nationkey = nat.n_nationkey)
  AND li.l_shipdate <= d.event_end AND li.l_receiptdate >= d.event_start
  AND o.o_orderdate >= date('1994-07-01') AND o.o_orderdate <= date('1996-06-30')
WITH d, c, count(DISTINCT o) AS orders, count(li) AS lines
OPTIONAL MATCH (other:Document)-[:ABOUT_CUSTOMER]->(c)
RETURN d.doc_id AS strike_doc, c.c_custkey AS customer, orders, lines, collect(DISTINCT other.doc_id) AS other_docs
ORDER BY strike_doc, customer"""
cy = engine.execute(CYPHER, language="cypher", return_type="list")
cy_rows = sorted((key(r["strike_doc"]), key(r["customer"]), key(r["orders"]), key(r["lines"]), tuple(sorted(r["other_docs"] or [])))
                 for r in cy)
CHECKS["search first: SPARQL = Cypher"] = cy_rows == first
print(f"Cypher: {len(cy)} rows, identical to the SPARQL rows: {cy_rows == first}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Search inside the query: one statement
# MAGIC
# MAGIC The search is a `SERVICE <https://w3id.org/prograph/search>` block over the index (the `chunk_vec` declaration),
# MAGIC and ProGraph compiles the whole question to one SQL statement: `vector_search` for the hits, then the chunks,
# MAGIC the documents and TPC-H.

# COMMAND ----------

SEARCH = f"""SERVICE <https://w3id.org/prograph/search> {{
    [] pgs:index "chunk_vec" ; pgs:queryText "{PHRASE}" ; pgs:candidateLimit 5 ; pgs:result ?chunk .
  }}
  ?chunk rdfh:partOf ?d ."""
SEARCHED = P + QUESTION.format(hits=SEARCH)
print(SEARCHED)
t = time.time(); searched = as_rows(engine.execute(SEARCHED, language="sparql", return_type="list")); took = round(time.time() - t, 1)
print(f"{len(searched)} rows in {took} s, from one statement")
display(pd.DataFrame([(r[0], r[1], r[2], r[3], len(r[4])) for r in searched],
                     columns=["strike document", "customer", "orders", "lines", "other documents"]))

# COMMAND ----------

# What ProGraph says it does with the search (explain), and the statement it sends
print("\n".join(l for l in engine.explain(SEARCHED, language="sparql").splitlines() if l.strip().startswith("search ")))
sql_text = engine.to_sql(SEARCHED, language="sparql")
print(f"\n{len(sql_text):,} characters, vector_search called {sql_text.count('vector_search(')} time(s); the phrase is a bound "
      f"parameter: {PHRASE not in sql_text}\n")
start = sql_text.find("vector_search(")
print("..." + sql_text[max(0, start - 200):start + 400] + "...")

# COMMAND ----------

# The same answer as the search-first form: the search run by hand (a vector_search statement written directly), its
# documents passed as VALUES into the same question
with conn.cursor() as cur:
    cur.execute("SELECT DISTINCT c.doc_id FROM vector_search(index => :idx, query_text => :q, num_results => 5) v "
                "JOIN IDENTIFIER(:catalog || '.' || :schema || '.chunks') c ON c.chunk_id = v.chunk_id",
                {**A, "idx": INDEX, "q": PHRASE})
    by_hand = sorted(r[0] for r in cur.fetchall())
values_rows = as_rows(engine.execute(values_form(by_hand), language="sparql", return_type="list"))
CHECKS["search inside = search first (vector_search by hand)"] = searched == values_rows
print("the documents of the index's top 5 chunks:", by_hand)
print(f"search inside the query: {len(searched)} rows | search first, hits as VALUES: {len(values_rows)} rows | "
      f"equal: {searched == values_rows}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. The question answered exactly
# MAGIC
# MAGIC The search decides **which articles** are in scope, by meaning: the top 5 include strikes at other ports that read
# MAGIC alike. The query never reads an article's text; it reads the facts extracted from each one. Each hit, the article
# MAGIC it belongs to, and those facts:

# COMMAND ----------

SCORED = SEARCH.replace("pgs:result ?chunk .", "pgs:result ?chunk ; pgs:score ?score .")
PROVENANCE = P + f"""SELECT ?doc ?score ?title ?type ?port ?nation ?start ?end WHERE {{
  {SCORED}
  OPTIONAL {{ ?d rdfh:title ?title }} OPTIONAL {{ ?d rdfh:event_type ?type }} OPTIONAL {{ ?d rdfh:port ?port }}
  OPTIONAL {{ ?d rdfh:aboutNation ?n . ?n rdfh:n_name ?nation }}
  OPTIONAL {{ ?d rdfh:event_start ?start }} OPTIONAL {{ ?d rdfh:event_end ?end }}
  BIND (STRAFTER(STR(?d), "/doc/") AS ?doc)
}} ORDER BY DESC(?score) ?doc"""
display(pd.DataFrame([{k: plain(v) for k, v in r.items()} for r in engine.execute(PROVENANCE, language="sparql", return_type="list")]))

# COMMAND ----------

# Impact per strike: first with a naive exact filter on the extracted type, then narrowed by the graph's own facts
IMPACT = P + """SELECT ?doc ?nation ?start ?end (COUNT(DISTINCT ?order) AS ?orders) (COUNT(DISTINCT ?li) AS ?lines)
       (COUNT(DISTINCT ?cust) AS ?customers) WHERE {{
  {search}
  ?d rdfh:event_type ?type ; rdfh:port ?port ; rdfh:aboutNation ?nat ; rdfh:event_start ?start ; rdfh:event_end ?end .
  ?nat rdfh:n_name ?nation .
  ?li a rdfh:lineitem ; rdfh:lHasOrder ?order ; rdfh:lHasSupplier ?supp ; rdfh:l_shipdate ?sd ; rdfh:l_receiptdate ?rd ; rdfh:l_shipmode "SHIP" .
  ?order rdfh:oHasCustomer ?cust ; rdfh:o_orderdate ?od .
  ?cust rdfh:key_account true ; rdfh:cHasNation ?cn .
  ?supp rdfh:sHasNation ?sn .
  FILTER ({scope} && (?cn = ?nat || ?sn = ?nat) && ?sd <= ?end && ?rd >= ?start
          && ?od >= "1994-07-01"^^xsd:date && ?od <= "1996-06-30"^^xsd:date)
  BIND (STRAFTER(STR(?d), "/doc/") AS ?doc)
}} GROUP BY ?doc ?nation ?start ?end ORDER BY ?doc"""
HAMBURG = 'CONTAINS(LCASE(?type), "strike") && CONTAINS(LCASE(?port), "hamburg")'


def impact(scope):
    rows = [{k: plain(v) for k, v in r.items()}
            for r in engine.execute(IMPACT.format(search=SEARCH, scope=scope), language="sparql", return_type="list")]
    frame = pd.DataFrame(rows)
    totals = {c: int(frame[c].astype(int).sum()) for c in ("orders", "lines")} if len(frame) else {"orders": 0, "lines": 0}
    return frame, totals


naive, t1 = impact('?type = "strike"')
print(f"naive (extracted type exactly 'strike'): {t1['orders']} orders over {len(naive)} strikes. An exact match misses "
      "a strike typed otherwise (such as 'dock worker strike') and keeps strikes at other ports")
display(naive)
precise, t2 = impact(HAMBURG)
TOTAL = IMPACT.replace("""SELECT ?doc ?nation ?start ?end (COUNT(DISTINCT ?order) AS ?orders) (COUNT(DISTINCT ?li) AS ?lines)
       (COUNT(DISTINCT ?cust) AS ?customers) WHERE {{""", "SELECT (COUNT(DISTINCT ?cust) AS ?customers) WHERE {{").replace(
    "}} GROUP BY ?doc ?nation ?start ?end ORDER BY ?doc", "}}")
customers = int(plain(engine.execute(TOTAL.format(search=SEARCH, scope=HAMBURG), language="sparql", return_type="list")[0]["customers"]))
print(f"narrowed by the graph's facts (port Hamburg, type contains 'strike'): {t2['orders']} orders, {t2['lines']} lines, "
      f"{customers} key-account customers exposed, over the {len(precise)} Hamburg strike(s) the search found")
display(precise)

# COMMAND ----------

# Evidence: one exposed order traced back to the article that put it in the answer
EVIDENCE = P + f"""SELECT ?doc ?port ?strike_nation ?start ?end ?order ?line ?shipped ?received ?customer_nation ?supplier_nation WHERE {{
  {SEARCH}
  ?d rdfh:event_type ?type ; rdfh:port ?port ; rdfh:aboutNation ?nat ; rdfh:event_start ?start ; rdfh:event_end ?end .
  ?nat rdfh:n_name ?strike_nation .
  ?li a rdfh:lineitem ; rdfh:lHasOrder ?o ; rdfh:lHasSupplier ?supp ; rdfh:l_shipdate ?shipped ; rdfh:l_receiptdate ?received ;
      rdfh:l_shipmode "SHIP" .
  ?o rdfh:oHasCustomer ?cust ; rdfh:o_orderdate ?od .
  ?cust rdfh:key_account true ; rdfh:cHasNation ?cn . ?cn rdfh:n_name ?customer_nation .
  ?supp rdfh:sHasNation ?sn . ?sn rdfh:n_name ?supplier_nation .
  FILTER ({HAMBURG} && (?cn = ?nat || ?sn = ?nat)
          && ?shipped <= ?end && ?received >= ?start && ?od >= "1994-07-01"^^xsd:date && ?od <= "1996-06-30"^^xsd:date)
  BIND (STRAFTER(STR(?d), "/doc/") AS ?doc)
  BIND (STRAFTER(STR(?o), "/orders/") AS ?order)
  BIND (STRAFTER(STR(?li), "/lineitem/") AS ?line)
}} ORDER BY ?doc ?order LIMIT 1"""
ev = engine.execute(EVIDENCE, language="sparql", return_type="list")
if ev:
    row = {k: plain(v) for k, v in ev[0].items()}
    print(f"order {row['order']} (line item {row['line']}) is exposed because {row['doc']} reports a strike at {row['port']} "
          f"({row['strike_nation']}) from {row['start']} to {row['end']}; the line shipped {row['shipped']} and was received "
          f"{row['received']} (in transit during it), customer in {row['customer_nation']}, supplier in {row['supplier_nation']}")
CHECKS["the Hamburg strike answered exactly"] = t2["orders"] > 0 and bool(ev)

# COMMAND ----------

# MAGIC %md
# MAGIC **Search gives recall; the graph gives precision.** The search decides scope: the top 5 by meaning, approximate,
# MAGIC so strikes elsewhere that read alike are included. The graph narrows them by the facts extracted from each article,
# MAGIC and every row names its article, so the scope is auditable. Those facts are only as good as the extraction:
# MAGIC free-text fields such as the event type vary ("strike", "dock worker strike", "dock walkout/strike"), so match them
# MAGIC loosely, as the filter above does. The search score picks the articles; it does not weight the answer.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Hybrid search: the same index, nearest neighbours fused with full-text matches
# MAGIC
# MAGIC `query_type: hybrid` in a declaration's `databricks` index makes its `vector_search` call hybrid; the query does
# MAGIC not change, only the declaration's name. Each phrase searched both ways, top 5. The hybrid score is a fused rank
# MAGIC score, comparable only within one search.

# COMMAND ----------

def top_docs(decl, phrase):
    q = P + f"""SELECT DISTINCT ?doc WHERE {{
  SERVICE <https://w3id.org/prograph/search> {{ [] pgs:index "{decl}" ; pgs:queryText "{phrase}" ; pgs:candidateLimit 5 ; pgs:result ?chunk }}
  ?chunk rdfh:partOf ?d . BIND (STRAFTER(STR(?d), "/doc/") AS ?doc) }} ORDER BY ?doc"""
    return [plain(r["doc"]) for r in engine.execute(q, language="sparql", return_type="list")]


phrases = [PHRASE, "Ostard Woodcraft GmbH", "Hestton Garage Supply S.A.", "C10930136"]
display(pd.DataFrame([{"phrase": ph, "nearest neighbours": " ".join(top_docs("chunk_vec", ph)),
                       "hybrid": " ".join(top_docs("chunk_hybrid", ph))} for ph in phrases]))
HYBRID = SEARCHED.replace('"chunk_vec"', '"chunk_hybrid"')
print("\n".join(l for l in engine.explain(HYBRID, language="sparql").splitlines() if l.strip().startswith("search ")))
hybrid_rows = as_rows(engine.execute(HYBRID, language="sparql", return_type="list"))
print(f"strike question: nearest neighbours {len(searched)} rows, hybrid {len(hybrid_rows)} rows, "
      f"{len(set(searched) & set(hybrid_rows))} in common")
print("strikes reaching the answer: nearest neighbours", sorted({r[0] for r in searched}), "| hybrid", sorted({r[0] for r in hybrid_rows}))

# COMMAND ----------

# MAGIC %md
# MAGIC Measured over this kit (10 questions, 16 name and code lookups, the strike question), hybrid changes no question's
# MAGIC verdict; names are found a little more often (customer names 11 of 17 relevant documents in the top 5, against
# MAGIC 8); codes such as order and document numbers mostly miss either way. Exact codes and places are the graph's job:
# MAGIC filter on the extracted fields, as section 3 does.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. The graph narrows the search
# MAGIC
# MAGIC The other direction: the graph gives a set (the ten key-account customers with the most late lines in the window,
# MAGIC with the documents about each), and the search runs only over those documents.

# COMMAND ----------

LATE = P + """SELECT ?customer (COUNT(DISTINCT ?li) AS ?late_lines) (GROUP_CONCAT(DISTINCT ?doc_id; separator=" ") AS ?docs) WHERE {
  ?li a rdfh:lineitem ; rdfh:lHasOrder ?o ; rdfh:l_receiptdate ?rd ; rdfh:l_commitdate ?cd .
  ?o rdfh:oHasCustomer ?cust ; rdfh:o_orderdate ?od .
  ?cust rdfh:key_account true .
  ?d rdfh:aboutCustomer ?cust .
  FILTER (?rd > ?cd && ?od >= "1994-07-01"^^xsd:date && ?od <= "1996-06-30"^^xsd:date)
  BIND (STRAFTER(STR(?cust), "/customer/") AS ?customer)
  BIND (STRAFTER(STR(?d), "/doc/") AS ?doc_id)
} GROUP BY ?customer ORDER BY DESC(?late_lines) xsd:integer(?customer) LIMIT 10"""
late = [(key(r["customer"]), key(r["late_lines"]), key(r["docs"]).split()) for r in engine.execute(LATE, language="sparql", return_type="list")]
display(pd.DataFrame([(a, b, len(c)) for a, b, c in late], columns=["customer", "late lines", "documents about it"]))
their_docs = sorted({d for _, _, docs_ in late for d in docs_})
ASK = "late delivery, order not arrived, please advise ETA"
narrowed = index.similarity_search(query_text=ASK, columns=["doc_id", "type"], num_results=5, filters={"doc_id": their_docs})
everyone = index.similarity_search(query_text=ASK, columns=["doc_id", "type"], num_results=5)
print(f"search {ASK!r} over the {len(their_docs)} documents about those customers:")
display(pd.DataFrame(narrowed["result"]["data_array"], columns=["doc_id", "type", "score"]))
print("the same search over every document:")
display(pd.DataFrame(everyone["result"]["data_array"], columns=["doc_id", "type", "score"]))
CHECKS["graph-narrowed search stays in the set"] = all(r[0] in their_docs for r in narrowed["result"]["data_array"])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. The limit of top-k search
# MAGIC
# MAGIC A question about one event or one company is right from a top 5: its document is found, and the graph completes
# MAGIC the answer. A question that needs many documents (all late-delivery complaints) gets only the 5 the search returns:
# MAGIC a limit of top-k search, not of the graph. Measured over the kit's 10 questions (`src/kit/step4`), 5 are fully
# MAGIC right. Question 1, below, is one strike.

# COMMAND ----------

sys.path.insert(0, f"{FILES}/step4")
import step4_lib as L
from rdfh_schema import build_schema

expected = {e["n"]: e for e in json.load(open(f"{FILES}/step4/step4_expected.json"))}
with conn.cursor() as cur:
    cur.execute("SELECT doc_id, type, entities FROM IDENTIFIER(:catalog || '.' || :schema || '.documents')", A)
    docs = {d: {"type": t, "entities": list(e)} for d, t, e in cur.fetchall()}
    cur.execute("SELECT doc_id, subject, predicate, object FROM IDENTIFIER(:catalog || '.' || :schema || '.ground_truth')", A)
    gt = {}
    for d, s_, p_, o_ in cur.fetchall():
        gt.setdefault(d, []).append((s_, p_, o_))
    cur.execute("SELECT c_custkey FROM IDENTIFIER(:catalog || '.' || :schema || '.focus_customers')", A)
    focus = [r[0] for r in cur.fetchall()]
tpch_engine = ProGraph(backend="databricks_sql", connection=conn, schema=build_schema(lambda n: f"{TPCH}.{n}"))

q1 = L.QUESTIONS[0]
print("Question 1:", expected[1]["question"])
res = index.similarity_search(query_text=q1["search"], columns=["doc_id", "type"], num_results=25)
top = list(dict.fromkeys(r[0] for r in res["result"]["data_array"]))[:5]
rel = expected[1]["relevant_docs"][0]
print(f"search: {q1['search']!r} -> top 5 {top}; relevant documents in all: {len(rel)}, in the top 5: {sum(d in rel for d in top)}")
_, sparql, _ = L.fill(q1, [L.relevant(q1, top, docs)], docs, gt, focus)[0]
rows = L.rows_of(tpch_engine.execute(sparql, language="sparql")) if sparql else []
want = expected[1]["expected"][0]["rows"]
print(f"graph answer from the top 5: {len(rows)} orders; expected {len(want)}; "
      f"in common {len({tuple(r) for r in rows} & {tuple(r) for r in want})}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. BM25 on Lakebase (optional)
# MAGIC
# MAGIC Keyword search suits codes and names. Where a Lakebase project with Lakebase Search (the `lakebase_text` extension)
# MAGIC is set up, give its endpoint (`projects/<project>/branches/<branch>/endpoints/<endpoint>`) and host in the widgets.
# MAGIC This section copies the chunks into a schema of that database named after this kit's schema, builds a BM25 index,
# MAGIC searches it, and passes the hits into the same graph query as section 1: hits in, graph out. With the widget empty
# MAGIC it is skipped.
# MAGIC
# MAGIC ProGraph can also run the BM25 search inside a SPARQL query on Lakebase itself (its search guide, "Search on
# MAGIC Lakebase"); that needs the `adbc-driver-postgresql` package, which this kit's wheels do not carry.

# COMMAND ----------

LAKEBASE = dbutils.widgets.get("lakebase_endpoint").strip()
if not LAKEBASE:
    print("no Lakebase endpoint given: BM25 skipped")
else:
    import psycopg2
    from databricks.sdk import WorkspaceClient

    w = WorkspaceClient()
    token = w.postgres.generate_database_credential(endpoint=LAKEBASE).token
    pg = psycopg2.connect(host=dbutils.widgets.get("lakebase_host"), dbname=dbutils.widgets.get("lakebase_database"),
                          user=w.current_user.me().user_name, password=token, sslmode="require")
    pg.autocommit = True
    chunks = spark.table(f"{KIT}.chunks").select("chunk_id", "doc_id", "text").collect()
    with pg.cursor() as c:
        c.execute("CREATE EXTENSION IF NOT EXISTS lakebase_text")
        c.execute(f'CREATE SCHEMA IF NOT EXISTS "{SCHEMA}"')
        c.execute(f'CREATE TABLE IF NOT EXISTS "{SCHEMA}".chunks (chunk_id text PRIMARY KEY, doc_id text, text text, '
                  "body_tsv tsvector GENERATED ALWAYS AS (to_tsvector('english', text)) STORED)")
        c.executemany(f'INSERT INTO "{SCHEMA}".chunks (chunk_id, doc_id, text) VALUES (%s, %s, %s) '
                      "ON CONFLICT (chunk_id) DO UPDATE SET doc_id = EXCLUDED.doc_id, text = EXCLUDED.text",
                      [(r.chunk_id, r.doc_id, r.text) for r in chunks])
        c.execute(f'CREATE INDEX IF NOT EXISTS chunks_body_bm25 ON "{SCHEMA}".chunks USING lakebase_bm25 (body_tsv)')
        c.execute(f'REINDEX INDEX "{SCHEMA}".chunks_body_bm25')  # BM25 scores use the statistics of the last build
        c.execute(f'SET search_path = "{SCHEMA}", public')
        c.execute("SELECT doc_id, -(body_tsv <@> to_bm25query(to_tsvector('english', %s), 'chunks_body_bm25')) AS score "
                  "FROM chunks ORDER BY body_tsv <@> to_bm25query(to_tsvector('english', %s), 'chunks_body_bm25'), chunk_id LIMIT 5",
                  (PHRASE, PHRASE))
        bm25 = c.fetchall()
    display(pd.DataFrame(bm25, columns=["doc_id", "score"]))
    bm25_rows = as_rows(engine.execute(values_form(list(dict.fromkeys(d for d, _ in bm25))), language="sparql", return_type="list"))
    print(f"BM25 hits into the graph: {len(bm25_rows)} rows; strikes reaching the answer: {sorted({r[0] for r in bm25_rows})}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check

# COMMAND ----------

display(pd.DataFrame(list(CHECKS.items()), columns=["check", "passed"]))
assert all(CHECKS.values()), CHECKS
print(f"The dock strike in Hamburg: {t2['orders']} key-account orders, {t2['lines']} lines and {customers} customers exposed.")
