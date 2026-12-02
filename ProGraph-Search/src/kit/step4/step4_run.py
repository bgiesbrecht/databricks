"""Step 4c: for each demo question, search the chunk index, fill the SPARQL from the hit documents,
run it with ProGraph over samples.tpch_sf100 on a SQL warehouse, and score against the expected answer.

  pip install databricks-vectorsearch databricks-sql-connector
  pip install prograph==1.4.1   (ProGraph 1.4.1 from PyPI, or main)
  export DATABRICKS_HOST=... DATABRICKS_TOKEN=... DATABRICKS_SQL_WAREHOUSE_ID=...
  python step4_run.py --kit <catalog.schema> [--tpch samples.tpch_sf100] [--endpoint prograph_search_vs] > step4_results.json

Scoring, per question: hits@5 = how many of the top 5 distinct documents are relevant (the question's documents of the
listed types), found = at least one relevant document in the top 5, and joined = the SPARQL answer filled from the hits
equals the expected answer (which assumes every relevant document was found; with fewer hits the answer can be a subset,
reported as 'partial').
"""
import argparse, json, os, sys
from databricks import sql as dbsql
from databricks.vector_search.client import VectorSearchClient
from prograph import ProGraph
from rdfh_schema import build_schema
import step4_lib as L

ap = argparse.ArgumentParser()
ap.add_argument("--kit", required=True); ap.add_argument("--index", default=None); ap.add_argument("--tpch", default="samples.tpch_sf100"); ap.add_argument("--endpoint", default="prograph_search_vs")
a = ap.parse_args()
conn = dbsql.connect(server_hostname=os.environ["DATABRICKS_HOST"].replace("https://", ""),
                     http_path=f"/sql/1.0/warehouses/{os.environ['DATABRICKS_SQL_WAREHOUSE_ID']}", access_token=os.environ["DATABRICKS_TOKEN"])
cur = conn.cursor()
cur.execute(f"SELECT doc_id, type, entities FROM {a.kit}.documents")
docs = {r[0]: {"type": r[1], "entities": list(r[2])} for r in cur.fetchall()}
cur.execute(f"SELECT doc_id, subject, predicate, object FROM {a.kit}.ground_truth")
gt = {}
for d, s, p, o in cur.fetchall():
    gt.setdefault(d, []).append((s, p, o))
cur.execute(f"SELECT c_custkey FROM {a.kit}.focus_customers")
focus = [r[0] for r in cur.fetchall()]
engine = ProGraph(backend="databricks_sql", connection=conn, schema=build_schema(lambda n: f"{a.tpch}.{n}"))
index = VectorSearchClient().get_index(a.endpoint, a.index or f"{a.kit}.doc_chunks_idx")
expected = {e["n"]: e for e in json.load(open(os.path.join(L.HERE, "step4_expected.json")))}

out = []
for q in L.QUESTIONS:
    search = expected[q["n"]]["search"]  # the corpus's (question 3 names its own customer)
    searches = search if isinstance(search, list) else [search]
    hits, report = [], []
    for i, text in enumerate(searches):
        res = index.similarity_search(query_text=text, columns=["doc_id", "type"], num_results=25)
        top = list(dict.fromkeys(r[0] for r in res["result"]["data_array"]))[:5]
        rel = expected[q["n"]]["relevant_docs"][i]
        report.append({"query": text, "top5": top, "relevant_in_top5": [d for d in top if d in rel], "relevant": rel})
        hits.append(L.relevant(q, top, docs, i))
    runs = []
    exp_by = {tuple(e["for_docs"] or []): e for e in expected[q["n"]]["expected"]}
    for g, sparql, vals in L.fill(q, hits, docs, gt, focus):
        exp = exp_by.get(tuple(g or []), expected[q["n"]]["expected"][0])
        rows = L.rows_of(engine.execute(sparql, language="sparql")) if sparql else None
        verdict = "match" if rows == exp["rows"] else ("partial" if rows and exp["rows"] and all(r in exp["rows"] for r in rows) else "differs")
        runs.append({"for_docs": g, "rows": rows, "expected": exp["rows"], "joined": verdict})
    out.append({"n": q["n"], "search": report, "found": all(r["relevant_in_top5"] for r in report),
                "hits_at_5": [len(r["relevant_in_top5"]) for r in report], "runs": runs})
    print(q["n"], out[-1]["hits_at_5"], [r["joined"] for r in runs], file=sys.stderr)
json.dump(out, sys.stdout, indent=1)
