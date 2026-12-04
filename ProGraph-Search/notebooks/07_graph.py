# Databricks notebook source
# MAGIC %md
# MAGIC # 07 Graph: the documents and TPC-H as one graph
# MAGIC
# MAGIC **What it does.** Maps TPC-H and the documents into one graph with ProGraph (`src/kit/a1/a1_mapping.yaml`): a
# MAGIC document is a node with edges to the orders, line items, customers, suppliers and nations it is about, and its
# MAGIC fields (event type, port, dates, brand, material, amounts) are its properties. Each question below is asked in
# MAGIC SPARQL and in Cypher; both compile to one SQL statement over the tables, run on the SQL warehouse, and give the
# MAGIC same rows. Nothing is copied.
# MAGIC
# MAGIC **Reads.** `doc_fields`, `doc_lines`, `customer_ka`, `supplier_n` and `documents` in `<catalog>.<schema>`, and
# MAGIC TPC-H. The wheels on the Volume (notebook 00).
# MAGIC
# MAGIC **Writes.** Nothing.
# MAGIC
# MAGIC **Costs.** No model calls. A few minutes of the SQL warehouse: each question joins TPC-H SF100's 600 million line
# MAGIC items.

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

import os, time, warnings
import pandas as pd
from databricks import sql as dbsql
from databricks.sdk.core import Config
from prograph import ProGraph
from prograph.config import load_config

warnings.simplefilter("ignore")
pd.set_option("display.max_colwidth", 120)
dbutils.widgets.text("catalog", "main", "catalog")
dbutils.widgets.text("schema", "prograph_search", "schema")
dbutils.widgets.text("volume", "kit", "volume")
dbutils.widgets.text("tpch", "samples.tpch_sf100", "TPC-H SF100 schema")
dbutils.widgets.text("warehouse_id", "", "serverless SQL warehouse id")

KIT = f"{dbutils.widgets.get('catalog')}.{dbutils.widgets.get('schema')}"
A = {"catalog": dbutils.widgets.get("catalog"), "schema": dbutils.widgets.get("schema")}
TPCH, WAREHOUSE = dbutils.widgets.get("tpch"), dbutils.widgets.get("warehouse_id")
assert WAREHOUSE, "set the warehouse_id widget"
FILES = os.path.abspath("../src/kit")  # the kit's mapping and helpers, beside notebooks/

cfg = Config()
conn = dbsql.connect(server_hostname=cfg.host.replace("https://", ""), http_path=f"/sql/1.0/warehouses/{WAREHOUSE}",
                     credentials_provider=lambda: cfg.authenticate)
print("warehouse", WAREHOUSE)

# The graph: TPC-H and the documents in one mapping, queried through ProGraph on the warehouse
schema = load_config(f"{FILES}/a1/a1_mapping.yaml", variables={"tpch": TPCH, "kit": KIT}).to_schema()
engine = ProGraph(backend="databricks_sql", schema=schema, connection=conn)

P = "PREFIX rdfh: <http://lod2.eu/schemas/rdfh#>\nPREFIX a: <http://example.org/arvenholt#>\nPREFIX xsd: <http://www.w3.org/2001/XMLSchema#>\n"
WINDOW_S = '?od >= "1994-07-01"^^xsd:date && ?od <= "1996-06-30"^^xsd:date'
WINDOW_C = "o.o_orderdate >= date('1994-07-01') AND o.o_orderdate <= date('1996-06-30')"
AGREE = {}


def key(v):
    """A value as both languages give it: an IRI's last segment, a term's text."""
    if isinstance(v, dict):
        v = v.get("value")
    return str(v).rsplit("/", 1)[-1]


def run_both(name, sparql, cypher, join_first_two=False):
    """Run one question in SPARQL, then the same question in Cypher; the SPARQL rows, and whether the two agree."""
    out = {}
    for lang, text in (("sparql", sparql), ("cypher", cypher)):
        t = time.time()
        rows = engine.execute(text, language=lang, return_type="list")
        vals = [list(r.values()) for r in rows]
        if lang == "cypher" and join_first_two:
            vals = [[f"{v[0]}_{v[1]}"] + v[2:] for v in vals]
        out[lang] = ([[key(x) for x in v] for v in vals], round(time.time() - t, 1))
    same = sorted(map(tuple, out["sparql"][0])) == sorted(map(tuple, out["cypher"][0]))
    AGREE[name] = (len(out["sparql"][0]), same)
    print(f"SPARQL: {len(out['sparql'][0])} rows in {out['sparql'][1]} s. The same question in Cypher: "
          f"{len(out['cypher'][0])} rows in {out['cypher'][1]} s, identical: {same}")
    return out["sparql"][0]

# COMMAND ----------

# MAGIC %md
# MAGIC ## The documents

# COMMAND ----------

with conn.cursor() as cur:
    cur.execute(f"""SELECT count(*) AS documents, count(DISTINCT type) AS types,
  count_if(format = 'pdf') AS pdf, count_if(format = 'pdf (scanned)') AS scanned_pdf, count_if(format = 'docx') AS docx,
  count_if(format = 'edi x12') AS edi_x12, count_if(format = 'html') AS html, count_if(format = 'eml') AS eml
FROM IDENTIFIER(:catalog || '.' || :schema || '.documents') WHERE doc_id IN (SELECT doc_id FROM IDENTIFIER(:catalog || '.' || :schema || '.doc_fields'))""", A)
    display(cur.fetchall_arrow().to_pandas())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Start from the Hamburg strike
# MAGIC
# MAGIC news_item-010, "Dock walkout at Hamburg terminal", is a web page. Notebook 04 read its event type, port, country
# MAGIC and dates; notebook 05 resolved the country to TPC-H's nation GERMANY. In the graph it is a node with an edge to
# MAGIC that nation.

# COMMAND ----------

STRIKE = P + """SELECT ?title ?type ?port ?nation ?start ?end WHERE {
  <http://example.org/arvenholt/doc/news_item-010> rdfh:title ?title ; rdfh:event_type ?type ; rdfh:port ?port ;
      rdfh:aboutNation ?n ; rdfh:event_start ?start ; rdfh:event_end ?end .
  ?n rdfh:n_name ?nation .
}"""
strike = engine.execute(STRIKE, language="sparql", return_type="list")
display(pd.DataFrame([{k: key(v) for k, v in r.items()} for r in strike]))

# COMMAND ----------

# MAGIC %md
# MAGIC **Which key-account orders had sea-freight lines in transit while the strike lasted?** A line is exposed when its
# MAGIC customer or its supplier is in the strike's nation, it ships by sea, and it was shipped before the strike ended
# MAGIC and received after it began. The question reads only the document's fields and TPC-H: no document says which
# MAGIC orders were exposed.

# COMMAND ----------

Q11_SPARQL = P + f"""SELECT ?order (COUNT(?li) AS ?lines) WHERE {{
  VALUES ?d {{ <http://example.org/arvenholt/doc/news_item-010> }}
  ?d rdfh:aboutNation ?nat ; rdfh:event_start ?start ; rdfh:event_end ?end .
  ?li a rdfh:lineitem ; rdfh:lHasOrder ?order ; rdfh:lHasSupplier ?supp ; rdfh:l_shipdate ?sd ; rdfh:l_receiptdate ?rd ; rdfh:l_shipmode "SHIP" .
  ?order rdfh:oHasCustomer ?cust ; rdfh:o_orderdate ?od .
  ?cust rdfh:key_account true ; rdfh:cHasNation ?cn .
  ?supp rdfh:sHasNation ?sn .
  FILTER ((?cn = ?nat || ?sn = ?nat) && ?sd <= ?end && ?rd >= ?start && {WINDOW_S})
}} GROUP BY ?order ORDER BY ?order"""
Q11_CYPHER = f"""MATCH (d:Document {{doc_id: 'news_item-010'}})-[:ABOUT_NATION]->(nat:Nation)
MATCH (li:Lineitem)-[:L_HAS_ORDER]->(o:Orders)-[:O_HAS_CUSTOMER]->(c:Customer {{key_account: true}})-[:C_HAS_NATION]->(cn:Nation)
MATCH (li)-[:L_HAS_SUPPLIER]->(:Supplier)-[:S_HAS_NATION]->(sn:Nation)
WHERE li.l_shipmode = 'SHIP' AND (cn.n_nationkey = nat.n_nationkey OR sn.n_nationkey = nat.n_nationkey)
  AND li.l_shipdate <= d.event_end AND li.l_receiptdate >= d.event_start AND {WINDOW_C}
RETURN o.o_orderkey AS ord, count(li) AS lines ORDER BY ord"""
display(pd.DataFrame(run_both("strike", Q11_SPARQL, Q11_CYPHER), columns=["order", "lines in transit"]).head(10))

# COMMAND ----------

# The SQL ProGraph generates for the strike question's SPARQL: one statement over the warehouse's tables
sql_text = engine.to_sql(Q11_SPARQL, language="sparql")
print(f"{len(sql_text):,} characters\n")
print(sql_text[:2500] + ("\n..." if len(sql_text) > 2500 else ""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## How a document's references became edges
# MAGIC
# MAGIC Each printed reference was resolved to a TPC-H key in notebook 05: by a printed key, a name match, or a linked
# MAGIC document. A reference that did not resolve gives no edge.

# COMMAND ----------

with conn.cursor() as cur:
    cur.execute("""SELECT doc_id, doc_type, doc_date, order_printed_as, order_key, order_method, cust_name_printed_as, cust_key,
       cust_method, amount
FROM IDENTIFIER(:catalog || '.' || :schema || '.doc_fields') WHERE doc_id IN ('invoice-001', 'complaint_email-001', 'edi_810-001') ORDER BY doc_id""", A)
    display(cur.fetchall_arrow().to_pandas())

# COMMAND ----------

# MAGIC %md
# MAGIC The EDI 810 prints the buyer's PO number, not the seller's order number, as real EDI does: its order is reached
# MAGIC through the PO (the customer_po document that prints the same number), a linked document.

# COMMAND ----------

# MAGIC %md
# MAGIC ## More questions over the same graph

# COMMAND ----------

# A recall: key-account customers who bought recalled lines (the recall notice's brand and material, its period)
Q2_SPARQL = P + f"""SELECT ?cust (COUNT(DISTINCT ?li) AS ?lines) WHERE {{
  ?d a a:Document ; rdfh:event_type "recall" ; rdfh:brand ?brand ; rdfh:material ?mat ; rdfh:period_from ?from ; rdfh:period_to ?to .
  ?li a rdfh:lineitem ; rdfh:lHasOrder ?o ; rdfh:lHasPart ?p ; rdfh:l_shipdate ?sd .
  ?o rdfh:oHasCustomer ?cust ; rdfh:o_orderdate ?od .
  ?cust rdfh:key_account true .
  ?p rdfh:p_brand ?brand ; rdfh:p_type ?t .
  FILTER (STRENDS(?t, ?mat) && ?sd >= ?from && ?sd <= ?to && {WINDOW_S})
}} GROUP BY ?cust ORDER BY ?cust"""
Q2_CYPHER = f"""MATCH (d:Document {{event_type: 'recall'}})
MATCH (li:Lineitem)-[:L_HAS_ORDER]->(o:Orders)-[:O_HAS_CUSTOMER]->(c:Customer {{key_account: true}})
MATCH (li)-[:L_HAS_PART]->(p:Part)
WHERE p.p_brand = d.brand AND p.p_type ENDS WITH d.material
  AND li.l_shipdate >= d.period_from AND li.l_shipdate <= d.period_to AND {WINDOW_C}
RETURN c.c_custkey AS cust, count(DISTINCT li) AS lines ORDER BY cust"""
display(pd.DataFrame(run_both("recall", Q2_SPARQL, Q2_CYPHER), columns=["customer", "recalled lines"]).head(10))

# COMMAND ----------

# Credit memos: each credited line's return flag and price
Q9_SPARQL = P + """SELECT ?li ?rf ?ext ?disc ?tax WHERE {
  ?d a a:Document ; rdfh:doc_type "credit_memo" ; rdfh:aboutLineitem ?li .
  ?li rdfh:l_returnflag ?rf ; rdfh:l_lineextendedprice ?ext ; rdfh:l_linediscount ?disc ; rdfh:l_linetax ?tax .
} ORDER BY ?li"""
Q9_CYPHER = """MATCH (d:Document {doc_type: 'credit_memo'})-[:ABOUT_LINEITEM]->(li:Lineitem)
RETURN li.l_orderkey AS o, li.l_linenumber AS ln, li.l_returnflag AS rf, li.l_lineextendedprice AS ext,
       li.l_linediscount AS disc, li.l_linetax AS tax ORDER BY o, ln"""
display(pd.DataFrame(run_both("credit memos", Q9_SPARQL, Q9_CYPHER, join_first_two=True),
                     columns=["line", "return flag", "price", "discount", "tax"]).head(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check: the strike traced into TPC-H, and SPARQL and Cypher agree

# COMMAND ----------

display(pd.DataFrame([(k, n, same) for k, (n, same) in AGREE.items()], columns=["question", "rows", "SPARQL = Cypher"]))
s = {k: key(v) for k, v in strike[0].items()}
assert s["nation"] == "GERMANY" and "hamburg" in s["port"].lower(), s
assert all(same for _, same in AGREE.values()), AGREE
assert AGREE["strike"][0] > 0, "the strike question found no exposed order"
print(f"news_item-010 -> GERMANY -> {AGREE['strike'][0]} key-account orders with lines in transit during the strike. "
      "Next, 08_search_then_graph")
