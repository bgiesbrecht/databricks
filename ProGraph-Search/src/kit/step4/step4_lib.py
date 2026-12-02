"""Step 4: search plus graph. For each demo question: a search query over the chunk index, then a
SPARQL query over TPC-H (rdfh vocabulary, ProGraph's TPC-H SPARQL mapping) filled from the hit
documents' entities and ground-truth facts, and a comparison with the expected answer.

Shared by step4_run.py (warehouse + Vector Search) and step4_expected.py (local DuckDB).
"""
import json, os
from collections import Counter

INST = "http://lod2.eu/schemas/rdfh/"
PREFIX = "PREFIX rdfh: <http://lod2.eu/schemas/rdfh#>\nPREFIX xsd: <http://www.w3.org/2001/XMLSchema#>\n"
HERE = os.path.dirname(os.path.abspath(__file__))

EXPOSED = """SELECT ?order (COUNT(?li) AS ?lines) WHERE {{
  VALUES ?cust {{ {customers} }}
  ?li a rdfh:lineitem ; rdfh:l_has_order ?order ; rdfh:l_has_supplier ?supp ;
      rdfh:l_shipdate ?sd ; rdfh:l_receiptdate ?rd .
  ?order rdfh:o_has_customer ?cust ; rdfh:o_orderdate ?od .
  ?cust rdfh:c_has_nation ?cn .
  ?supp rdfh:s_has_nation ?sn .
  FILTER ((?cn = <{nation}> || ?sn = <{nation}>) && ?sd <= "{end}"^^xsd:date && ?rd >= "{start}"^^xsd:date
          && ?od >= "1994-07-01"^^xsd:date && ?od <= "1996-06-30"^^xsd:date)
}} GROUP BY ?order ORDER BY ?order"""

QUESTIONS = [
    {"n": 1, "search": "dock workers strike at a container terminal in Hamburg, ships diverted",
     "types": ["news_item"], "fill": {"nation": "entity:nation", "start": "gt:startDate", "end": "gt:expectedEnd", "customers": "focus"},
     "sparql": EXPOSED, "answer_shape": "orders with their exposed line counts"},
    {"n": 2, "search": "voluntary recall of steel parts, possible cracking under load, production lots",
     "types": ["recall_notice"], "fill": {"brand": "gt:affectsBrand", "material": "gt:affectsMaterial", "from": "gt:soldFrom", "to": "gt:soldTo", "customers": "focus"},
     "sparql": """SELECT ?cust (COUNT(?li) AS ?lines) WHERE {{
  VALUES ?cust {{ {customers} }}
  ?li a rdfh:lineitem ; rdfh:l_has_order ?o ; rdfh:l_has_part ?p ; rdfh:l_shipdate ?sd .
  ?o rdfh:o_has_customer ?cust ; rdfh:o_orderdate ?od .
  ?p rdfh:p_brand "{brand}" ; rdfh:p_type ?t .
  FILTER (STRENDS(?t, "{material}") && ?sd >= "{from}"^^xsd:date && ?sd <= "{to}"^^xsd:date && ?od >= "1994-07-01"^^xsd:date && ?od <= "1996-06-30"^^xsd:date)
}} GROUP BY ?cust ORDER BY ?cust""", "answer_shape": "customers that bought affected lines"},
    # question 3 searches for the customer its demo question names (search_of)
    {"n": 3, "search": "{customer name}", "types": None, "fill": {"customer": "entity:customer:top"},
     "sparql": """SELECT (COUNT(?li) AS ?lines) (SUM(IF(?rd > ?cd, 1, 0)) AS ?late) (SUM(IF(?rf = "R", 1, 0)) AS ?returned)
       (COUNT(DISTINCT ?o) AS ?orders) WHERE {{
  ?o rdfh:o_has_customer <{customer}> ; rdfh:o_orderdate ?od .
  ?li rdfh:l_has_order ?o ; rdfh:l_receiptdate ?rd ; rdfh:l_commitdate ?cd ; rdfh:l_returnflag ?rf .
  FILTER (?od >= "1994-07-01"^^xsd:date && ?od <= "1996-06-30"^^xsd:date)
}}""", "answer_shape": "the customer's lines, late lines, returned lines and orders in the window"},
    {"n": 4, "search": "notice of breach, late deliveries under the agreement, cure under Section 12",
     "types": ["breach_notice"], "fill": {"lines": "entity:lineitem"},
     "sparql": """SELECT ?li ?supp ?cust WHERE {{
  VALUES ?li {{ {lines} }}
  ?li rdfh:l_has_supplier ?supp ; rdfh:l_has_order ?o .
  ?o rdfh:o_has_customer ?cust .
}} ORDER BY ?li""", "answer_shape": "each cited line with its supplier and the customer it hit"},
    {"n": 5, "search": "fire at a supplier's plant, production suspended", "types": ["news_item"], "fill": {"supplier": "entity:supplier"},
     "sparql": """SELECT ?part (COUNT(?s2) AS ?alternatives) WHERE {{
  ?ps rdfh:ps_has_supplier <{supplier}> ; rdfh:ps_has_part ?part .
  ?ps2 rdfh:ps_has_part ?part ; rdfh:ps_has_supplier ?s2 .
  FILTER (?s2 != <{supplier}>)
}} GROUP BY ?part ORDER BY ?part""", "answer_shape": "the supplier's parts and how many other suppliers carry each"},
    {"n": 6, "search": "import licence required, measure and tariff heading, client bulletin", "types": ["trade_advisory"], "per_doc": True,
     "fill": {"nation": "gt:affectsNation", "material": "gt:affectsMaterial", "effective": "gt:effectiveFrom", "customers": "focus"},
     "sparql": """SELECT (COUNT(?li) AS ?lines) WHERE {{
  VALUES ?cust {{ {customers} }}
  ?li a rdfh:lineitem ; rdfh:l_has_order ?o ; rdfh:l_has_supplier ?s ; rdfh:l_has_part ?p ; rdfh:l_shipdate ?sd .
  ?o rdfh:o_has_customer ?cust ; rdfh:o_orderdate ?od .
  ?s rdfh:s_has_nation <{nation}> .
  ?p rdfh:p_type ?t .
  FILTER (STRENDS(?t, "{material}") && ?sd >= "{effective}"^^xsd:date && ?od >= "1994-07-01"^^xsd:date && ?od <= "1996-06-30"^^xsd:date)
}}""", "answer_shape": "per advisory, the focus lines it catches"},
    {"n": 7, "search": "late delivery, order not arrived, please advise ETA", "types": ["complaint_email", "call_log"], "fill": {"customers": "entity:customer"},
     "sparql": """SELECT ?cust (COUNT(?li) AS ?lines) (SUM(IF(?rd > ?cd, 1, 0)) AS ?late) WHERE {{
  VALUES ?cust {{ {customers} }}
  ?o rdfh:o_has_customer ?cust ; rdfh:o_orderdate ?od .
  ?li rdfh:l_has_order ?o ; rdfh:l_receiptdate ?rd ; rdfh:l_commitdate ?cd .
  FILTER (?od >= "1994-07-01"^^xsd:date && ?od <= "1996-06-30"^^xsd:date)
}} GROUP BY ?cust ORDER BY ?cust""", "answer_shape": "each complaining customer's lines and late lines in the window"},
    {"n": 8, "search": "final demand for payment, arbitration, amount claimed", "types": ["demand_letter", "arbitration_summary"],
     "fill": {"orders": "entity:order"},
     "sparql": """SELECT ?o ?total WHERE {{
  VALUES ?o {{ {orders} }}
  ?o rdfh:o_ordertotalprice ?total .
}} ORDER BY ?o""", "answer_shape": "the order totals behind the legal actions"},
    {"n": 9, "search": "credit memo for goods returned under a return authorization", "types": ["credit_memo"], "fill": {"lines": "entity:lineitem"},
     "sparql": """SELECT ?li ?rf ?ext ?disc ?tax WHERE {{
  VALUES ?li {{ {lines} }}
  ?li rdfh:l_returnflag ?rf ; rdfh:l_lineextendedprice ?ext ; rdfh:l_linediscount ?disc ; rdfh:l_linetax ?tax .
}} ORDER BY ?li""", "answer_shape": "each credited line's return flag and price, to recompute the credit"},
    {"n": 10, "search": ["dock workers strike at a container terminal in Hamburg, ships diverted", "late delivery complaint, payment reminder, return authorization"],
     "types": [["news_item"], ["complaint_email", "call_log", "return_authorisation", "account_notes", "dunning_letter"]],
     "fill": {"nation": "entity:nation@0", "start": "gt:startDate@0", "end": "gt:expectedEnd@0", "customers": "entity:customer@1"},
     "sparql": EXPOSED, "answer_shape": "orders of customers with a service document that the strike exposes"},
]


def search_of(q, question):
    """The search text: question 3's is the customer its demo question names (the pilot's Sereth Home Furnishings
    Ltda., the full run's Ostard Woodcraft GmbH); step4_expected.json records it and step4_run.py searches with it."""
    if q["n"] == 3:
        return question.split("our customer ", 1)[1].rsplit(" (customer ", 1)[0]
    return q["search"]


def iri(kind, key):
    table = {"customer": "customer", "supplier": "supplier", "part": "part", "order": "orders", "nation": "nation", "lineitem": "lineitem"}[kind]
    return f"{INST}{table}/{str(key).replace('-', '_')}"


def fill(q, hits, docs, gt, focus):
    """hits: list (per search) of doc_id lists; docs: doc_id -> {type, entities}; gt: doc_id -> [(s, p, o)]."""
    def pick(src, hit_docs):
        if src == "focus":
            return " ".join(f"<{iri('customer', k)}>" for k in focus)
        kind, _, arg = src.partition(":")
        if kind == "entity":
            cls, _, mode = arg.partition(":")
            vals = [e.split(":", 1)[1] for d in hit_docs for e in docs[d]["entities"] if e.split(":", 1)[0] == cls]
            if mode == "top":
                return iri(cls, Counter(vals).most_common(1)[0][0]) if vals else None
            if cls == "nation" or cls == "supplier":
                return iri(cls, vals[0]) if vals else None
            return " ".join(f"<{iri(cls, v)}>" for v in dict.fromkeys(vals)) or None
        if kind == "gt":
            for d in hit_docs:
                for s, p, o in gt.get(d, []):
                    if p == arg:
                        return iri("nation", o.split("/")[1]) if o.startswith("Nation/") else o
            return None
    out = []
    groups = [[d] for d in hits[0]] if q.get("per_doc") else [None]
    for g in groups:
        vals = {}
        for name, src in q["fill"].items():
            s, _, which = src.partition("@")
            i = int(which) if which else 0
            hit_docs = g if g is not None else hits[i]
            vals[name] = pick(s, hit_docs)
        if any(v is None for v in vals.values()):
            out.append((g, None, vals)); continue
        out.append((g, PREFIX + q["sparql"].format(**vals), vals))
    return out


def relevant(q, hit_docs, docs, i=0):
    types = q["types"][i] if q["types"] and isinstance(q["types"][0], list) else q["types"]
    return [d for d in hit_docs if types is None or docs[d]["type"] in types]


def rows_of(table):
    cols = table.column_names
    return [[str(v) if v is not None else None for v in r] for r in zip(*[table.column(c).to_pylist() for c in cols])]
