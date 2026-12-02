"""Step 4b: a Vector Search endpoint and a Delta Sync index on {kit}.chunks with managed embeddings.

  pip install databricks-vectorsearch
  python vector_search_setup.py --kit <catalog.schema> [--endpoint prograph_search_vs]

Authentication is the SDK's usual (DATABRICKS_HOST and DATABRICKS_TOKEN, or a notebook).
"""
import argparse, datetime, time
from databricks.vector_search.client import VectorSearchClient

ap = argparse.ArgumentParser()
ap.add_argument("--kit", required=True); ap.add_argument("--index", default=None); ap.add_argument("--endpoint", default="prograph_search_vs")
ap.add_argument("--embedding", default="databricks-gte-large-en")
a = ap.parse_args()
vsc = VectorSearchClient()
if a.endpoint not in [e["name"] for e in vsc.list_endpoints().get("endpoints", [])]:
    vsc.create_endpoint(name=a.endpoint, endpoint_type="STANDARD")
while vsc.get_endpoint(a.endpoint).get("endpoint_status", {}).get("state") != "ONLINE":
    print("waiting for the endpoint"); time.sleep(30)
index_name = a.index or f"{a.kit}.doc_chunks_idx"
try:
    index = vsc.get_index(a.endpoint, index_name)
except Exception:
    index = vsc.create_delta_sync_index(endpoint_name=a.endpoint, index_name=index_name, source_table_name=f"{a.kit}.chunks",
                                        pipeline_type="TRIGGERED", primary_key="chunk_id", embedding_source_column="text",
                                        embedding_model_endpoint_name=a.embedding)
index.wait_until_ready(verbose=True, timeout=datetime.timedelta(hours=1))  # the SDK wants a timedelta
index.sync()
print("index ready:", index_name)
