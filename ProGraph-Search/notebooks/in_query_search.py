# Databricks notebook source
# MAGIC %md
# MAGIC # Search inside the graph query
# MAGIC
# MAGIC The companion of `document_patterns_tpch`, section 5: there the search ran first and its hits went into the
# MAGIC graph query as `VALUES ?d { ... }`. Here the search is **inside** the SPARQL query, as a
# MAGIC `SERVICE <https://w3id.org/prograph/search>` block over the documents' AI Search index, and the whole question
# MAGIC compiles to **one SQL statement**: `vector_search` for the hits, then the chunks, documents and TPC-H.
# MAGIC
# MAGIC **ProGraph main at 675a29334, not yet released** (in-query search and hybrid search; the wheel is `1.4.4+g675a293`). It needs a
# MAGIC serverless SQL warehouse (Lakehouse RT is refused by name) and the index the bundle's setup job builds.

# COMMAND ----------

# Install from the wheels setup put on the Volume, with no index: the workspace needs no internet here.
import subprocess, sys
for w, d in (("catalog", "main"), ("schema", "prograph_search"), ("volume", "kit")):
    dbutils.widgets.text(w, d)
WHEELS = f"/Volumes/{dbutils.widgets.get('catalog')}/{dbutils.widgets.get('schema')}/{dbutils.widgets.get('volume')}/wheels"
subprocess.check_call([sys.executable, "-m", "pip", "install", "-q", "--no-index", "--find-links", WHEELS,
                       "prograph", "databricks-sql-connector", "databricks-vectorsearch", "pyyaml"])

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import os, tempfile, time, warnings
import pandas as pd
import yaml
from databricks import sql as dbsql
from databricks.sdk.core import Config
from prograph import ProGraph
from prograph.config import load_config

warnings.simplefilter("ignore")
for w, d, label in (("catalog", "main", "catalog"), ("schema", "prograph_search", "schema"), ("volume", "kit", "volume"),
                    ("tpch", "samples.tpch_sf100", "TPC-H SF100 schema"), ("warehouse_id", "", "serverless SQL warehouse id"),
                    ("vs_endpoint", "prograph_search_vs", "Vector Search endpoint"), ("vs_index", "", "Vector Search index (default <catalog>.<schema>.doc_chunks_idx)")):
    dbutils.widgets.text(w, d, label)
KIT = f"{dbutils.widgets.get('catalog')}.{dbutils.widgets.get('schema')}"   # the documents and what was read from them
TPCH = dbutils.widgets.get("tpch")                                           # TPC-H SF100
FILES = os.path.abspath("../src/kit")                                        # the kit's SQL, mapping and step 4 helpers (bundle files)
WAREHOUSE = dbutils.widgets.get("warehouse_id")
assert WAREHOUSE, "set the warehouse_id widget (or the bundle variable warehouse_id)"
VS_ENDPOINT, VS_INDEX = dbutils.widgets.get("vs_endpoint"), dbutils.widgets.get("vs_index") or f"{KIT}.doc_chunks_idx"
INDEX = VS_INDEX

cfg = Config()
conn = dbsql.connect(server_hostname=cfg.host.replace("https://", ""),
                     http_path=f"/sql/1.0/warehouses/{dbutils.widgets.get('warehouse_id')}",
                     credentials_provider=lambda: cfg.authenticate)

# The A1 mapping (TPC-H and the documents as one graph), plus the chunks, their document, and the search declaration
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
engine = ProGraph(backend="databricks_sql", schema=load_config(path, variables={"tpch": TPCH, "kit": KIT}).to_schema(), connection=conn)
print("search declaration in the mapping:")
print(yaml.safe_dump({"search": data["search"]}, sort_keys=False))

# COMMAND ----------

# MAGIC %md
# MAGIC ## The strike question, with the search inside the query

# COMMAND ----------

P = """PREFIX pgs: <https://w3id.org/prograph/search#>
PREFIX rdfh: <http://lod2.eu/schemas/rdfh#>
PREFIX a: <http://example.org/arvenholt#>
PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>
"""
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

SEARCHED = P + QUESTION.format(hits="""SERVICE <https://w3id.org/prograph/search> {
    [] pgs:index "chunk_vec" ; pgs:queryText "dock strike in Hamburg" ; pgs:candidateLimit 5 ; pgs:result ?chunk .
  }
  ?chunk rdfh:partOf ?d .""")
print(SEARCHED)

# COMMAND ----------

def key(v):
    return str(v.get("value") if isinstance(v, dict) else v).rsplit("/", 1)[-1]

def as_rows(rows):
    return sorted((key(r["strike_doc"]), key(r["customer"]), key(r["orders"]), key(r["lines"]),
                   tuple(sorted(key(r["other_docs"]).split() if r["other_docs"] else []))) for r in rows)

t = time.time(); searched = as_rows(engine.execute(SEARCHED, language="sparql", return_type="list")); took = round(time.time() - t, 1)
print(f"{len(searched)} rows in {took} s, from one statement")
display(pd.DataFrame([(r[0], r[1], r[2], r[3], len(r[4])) for r in searched],
                     columns=["strike document", "customer", "orders", "lines", "other documents"]))

# COMMAND ----------

# What ProGraph says it does with the search (explain), and the statement it sends
print("\n".join(l for l in engine.explain(SEARCHED, language="sparql").splitlines() if l.strip().startswith("search ")))
sql_text = engine.to_sql(SEARCHED, language="sparql")
print(f"\n{len(sql_text):,} characters, vector_search called {sql_text.count('vector_search(')} time(s); the phrase is a bound parameter: "
      f"{'dock strike in Hamburg' not in sql_text}\n")
start = sql_text.find("vector_search(")
print("..." + sql_text[max(0, start - 200):start + 400] + "...")

# COMMAND ----------

# MAGIC %md
# MAGIC ## So what: what the search contributes, and what the graph adds
# MAGIC
# MAGIC The search decides **which articles** are in scope. The query never reads an article's text: it reads the facts
# MAGIC extracted from each one (event type, port, nation, dates) and joins them to TPC-H. That gives the exposed orders,
# MAGIC lines and key-account customers, an answer no article contains.

# COMMAND ----------

# 1. Provenance: each hit, the article it belongs to, and the facts the graph reads from it
SEARCH = """SERVICE <https://w3id.org/prograph/search> {
    [] pgs:index "chunk_vec" ; pgs:queryText "dock strike in Hamburg" ; pgs:candidateLimit 5 ; pgs:result ?chunk ; pgs:score ?score .
  }
  ?chunk rdfh:partOf ?d ."""
PROVENANCE = P + f"""SELECT ?doc ?score ?title ?type ?port ?nation ?start ?end WHERE {{
  {SEARCH}
  OPTIONAL {{ ?d rdfh:title ?title }} OPTIONAL {{ ?d rdfh:event_type ?type }} OPTIONAL {{ ?d rdfh:port ?port }}
  OPTIONAL {{ ?d rdfh:aboutNation ?n . ?n rdfh:n_name ?nation }}
  OPTIONAL {{ ?d rdfh:event_start ?start }} OPTIONAL {{ ?d rdfh:event_end ?end }}
  BIND (STRAFTER(STR(?d), "/doc/") AS ?doc)
}} ORDER BY DESC(?score) ?doc"""
plain = lambda x: x.get("value") if isinstance(x, dict) else x
display(pd.DataFrame([{k: plain(v) for k, v in r.items()} for r in engine.execute(PROVENANCE, language="sparql", return_type="list")]))
print("Similar meaning is not the same place: only the hits whose extracted port is Hamburg are the strike the question asks about.")

# COMMAND ----------

# 2. Impact per strike: first with a naive exact filter on the extracted type, then narrowed by the graph's own facts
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

def impact(scope):
    rows = [{k: plain(v) for k, v in r.items()} for r in engine.execute(IMPACT.format(search=SEARCH, scope=scope), language="sparql", return_type="list")]
    frame = pd.DataFrame(rows)
    totals = {c: int(frame[c].astype(int).sum()) for c in ("orders", "lines")} if len(frame) else {"orders": 0, "lines": 0}
    return frame, totals

naive, t1 = impact('?type = "strike"')
print(f"naive (extracted type exactly 'strike'): {t1['orders']} orders over {len(naive)} strikes. It drops the actual Hamburg strike, "
      "typed 'dock worker strike', and keeps Bremerhaven and Le Havre")
display(naive)
precise, t2 = impact('CONTAINS(LCASE(?type), "strike") && CONTAINS(LCASE(?port), "hamburg")')
TOTAL = IMPACT.replace("""SELECT ?doc ?nation ?start ?end (COUNT(DISTINCT ?order) AS ?orders) (COUNT(DISTINCT ?li) AS ?lines)
       (COUNT(DISTINCT ?cust) AS ?customers) WHERE {{""", "SELECT (COUNT(DISTINCT ?cust) AS ?customers) WHERE {{").replace(
    "}} GROUP BY ?doc ?nation ?start ?end ORDER BY ?doc", "}}")
scope = 'CONTAINS(LCASE(?type), "strike") && CONTAINS(LCASE(?port), "hamburg")'
customers = int(plain(engine.execute(TOTAL.format(search=SEARCH, scope=scope), language="sparql", return_type="list")[0]["customers"]))
print(f"narrowed by the graph's facts (port Hamburg, type contains 'strike'): {t2['orders']} orders, {t2['lines']} lines, "
      f"{customers} key-account customers exposed, over the {len(precise)} Hamburg strikes")
display(precise)

# COMMAND ----------

# 3. Evidence: one exposed order traced back to the article that put it in the answer
EVIDENCE = P + f"""SELECT ?doc ?port ?strike_nation ?start ?end ?order ?line ?shipped ?received ?customer_nation ?supplier_nation WHERE {{
  {SEARCH}
  ?d rdfh:event_type ?type ; rdfh:port ?port ; rdfh:aboutNation ?nat ; rdfh:event_start ?start ; rdfh:event_end ?end .
  ?nat rdfh:n_name ?strike_nation .
  ?li a rdfh:lineitem ; rdfh:lHasOrder ?o ; rdfh:lHasSupplier ?supp ; rdfh:l_shipdate ?shipped ; rdfh:l_receiptdate ?received ;
      rdfh:l_shipmode "SHIP" .
  ?o rdfh:oHasCustomer ?cust ; rdfh:o_orderdate ?od .
  ?cust rdfh:key_account true ; rdfh:cHasNation ?cn . ?cn rdfh:n_name ?customer_nation .
  ?supp rdfh:sHasNation ?sn . ?sn rdfh:n_name ?supplier_nation .
  FILTER (CONTAINS(LCASE(?type), "strike") && CONTAINS(LCASE(?port), "hamburg") && (?cn = ?nat || ?sn = ?nat)
          && ?shipped <= ?end && ?received >= ?start && ?od >= "1994-07-01"^^xsd:date && ?od <= "1996-06-30"^^xsd:date)
  BIND (STRAFTER(STR(?d), "/doc/") AS ?doc)
  BIND (STRAFTER(STR(?o), "/orders/") AS ?order)
  BIND (STRAFTER(STR(?li), "/lineitem/") AS ?line)
}} ORDER BY ?doc ?order LIMIT 1"""
row = {k: plain(v) for k, v in engine.execute(EVIDENCE, language="sparql", return_type="list")[0].items()}
print(f"order {row['order']} (line item {row['line']}) is exposed because {row['doc']} reports a strike at {row['port']} ({row['strike_nation']}) "
      f"from {row['start']} to {row['end']}; the line shipped {row['shipped']} and was received {row['received']} (in transit during it), "
      f"customer in {row['customer_nation']}, supplier in {row['supplier_nation']}")

# COMMAND ----------

# MAGIC %md
# MAGIC **Search gives recall; the graph gives precision.** The search decides scope: the top 5 by meaning, approximate,
# MAGIC so a sixth strike is missed and strikes elsewhere that read alike are included (here Bremerhaven, Le Havre and
# MAGIC Southampton). The graph narrows them by the facts extracted from each article, and every row names its article, so
# MAGIC the scope is auditable. Those facts are only as good as the extraction: free-text fields such as the event type
# MAGIC vary ("strike", "dock worker strike", "dock walkout/strike"), so match them loosely or normalise them when
# MAGIC extracting. The search score picks the articles; it does not weight the answer.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Acceptance: the same answer as the search-first form
# MAGIC
# MAGIC The search run by hand (a `vector_search` statement written directly), its documents passed as `VALUES ?d { ... }`
# MAGIC into the same question (the main notebook's section 5b). The two answers must be equal.

# COMMAND ----------

with conn.cursor() as cur:
    cur.execute(f"SELECT DISTINCT c.doc_id FROM vector_search(index => '{INDEX}', query_text => :q, num_results => 5) v "
                f"JOIN {KIT}.chunks c ON c.chunk_id = v.chunk_id", {"q": "dock strike in Hamburg"})
    hits = sorted(r[0] for r in cur.fetchall())
print("the documents of the index's top 5 chunks:", hits)
VALUES_FORM = P + QUESTION.format(hits="VALUES ?d { " + " ".join(f"<http://example.org/arvenholt/doc/{d}>" for d in hits) + " }")
values_rows = as_rows(engine.execute(VALUES_FORM, language="sparql", return_type="list"))
print(f"search inside the query: {len(searched)} rows | search first, hits as VALUES: {len(values_rows)} rows | equal: {searched == values_rows}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Hybrid search: the same index, nearest neighbours fused with full-text matches
# MAGIC
# MAGIC `query_type: hybrid` in a declaration's `databricks` index makes its `vector_search` call hybrid; the query does
# MAGIC not change, only the declaration's name. Below, each phrase searched both ways, top 5: the documents found, and
# MAGIC for the strike question the graph's answer. The hybrid score is a fused rank score, comparable only within one search.

# COMMAND ----------

def top_docs(index, phrase):
    q = P + f"""SELECT DISTINCT ?doc WHERE {{
  SERVICE <https://w3id.org/prograph/search> {{ [] pgs:index "{index}" ; pgs:queryText "{phrase}" ; pgs:candidateLimit 5 ; pgs:result ?chunk }}
  ?chunk rdfh:partOf ?d . BIND (STRAFTER(STR(?d), "/doc/") AS ?doc) }} ORDER BY ?doc"""
    return [plain(r["doc"]) for r in engine.execute(q, language="sparql", return_type="list")]

phrases = ["dock strike in Hamburg", "Ostard Woodcraft GmbH", "Hestton Garage Supply S.A.", "C10930136"]
display(pd.DataFrame([{"phrase": ph, "ann": " ".join(top_docs("chunk_vec", ph)), "hybrid": " ".join(top_docs("chunk_hybrid", ph))}
                      for ph in phrases]))
print("\n".join(l for l in engine.explain(SEARCHED.replace('"chunk_vec"', '"chunk_hybrid"'), language="sparql").splitlines()
                if l.strip().startswith("search ")))
hybrid_rows = as_rows(engine.execute(SEARCHED.replace('"chunk_vec"', '"chunk_hybrid"'), language="sparql", return_type="list"))
print(f"strike question: ann {len(searched)} rows, hybrid {len(hybrid_rows)} rows, {len(set(searched) & set(hybrid_rows))} in common")
print("strikes reaching the answer: ann", sorted({r[0] for r in searched}), "| hybrid", sorted({r[0] for r in hybrid_rows}))

# COMMAND ----------

# MAGIC %md
# MAGIC **What hybrid changes here.** Measured over this kit (10 step 4 questions, 16 name and code lookups, the strike
# MAGIC question): no step 4 verdict changes; names are found a little more often (customer names 8 to 11 of 17 relevant
# MAGIC documents in the top 5); codes such as order and document numbers mostly miss either way. The strike question
# MAGIC brings in other ports' strikes under both, different ones. Exact codes and places are the graph's job: filter on
# MAGIC the extracted fields, as the impact cell does.
