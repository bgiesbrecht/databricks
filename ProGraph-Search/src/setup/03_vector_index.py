# Databricks notebook source
# MAGIC %md
# MAGIC # Setup 3: the Vector Search index over the chunks
# MAGIC
# MAGIC A Delta Sync index with a managed embedding model over `<catalog>.<schema>.chunks.text`, keyed by `chunk_id`,
# MAGIC on the endpoint named (made if it does not exist). Waits until the index holds every chunk.

# COMMAND ----------

import time
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.vectorsearch import (DeltaSyncVectorIndexSpecRequest, EmbeddingSourceColumn, EndpointType,
                                                  PipelineType, VectorIndexType)

for w, d in (("catalog", "main"), ("schema", "prograph_search"), ("vs_endpoint", "prograph_search_vs"), ("vs_index", ""),
             ("embedding_endpoint", "databricks-gte-large-en")):
    dbutils.widgets.text(w, d)
KIT = f"{dbutils.widgets.get('catalog')}.{dbutils.widgets.get('schema')}"
ENDPOINT, INDEX = dbutils.widgets.get("vs_endpoint"), dbutils.widgets.get("vs_index") or f"{KIT}.doc_chunks_idx"
w = WorkspaceClient()

if ENDPOINT not in [e.name for e in w.vector_search_endpoints.list_endpoints()]:
    w.vector_search_endpoints.create_endpoint_and_wait(name=ENDPOINT, endpoint_type=EndpointType.STANDARD)
print("endpoint", ENDPOINT, "online")

existing = [i.name for i in w.vector_search_indexes.list_indexes(endpoint_name=ENDPOINT)]
if INDEX not in existing:
    w.vector_search_indexes.create_index(
        name=INDEX, endpoint_name=ENDPOINT, primary_key="chunk_id", index_type=VectorIndexType.DELTA_SYNC,
        delta_sync_index_spec=DeltaSyncVectorIndexSpecRequest(
            source_table=f"{KIT}.chunks", pipeline_type=PipelineType.TRIGGERED,
            embedding_source_columns=[EmbeddingSourceColumn(name="text",
                                                            embedding_model_endpoint_name=dbutils.widgets.get("embedding_endpoint"))]))
else:
    w.vector_search_indexes.sync_index(index_name=INDEX)
want = spark.table(f"{KIT}.chunks").count()
for _ in range(240):  # up to 2 hours
    st = w.vector_search_indexes.get_index(INDEX).status
    if st.ready and (st.indexed_row_count or 0) >= want:
        break
    time.sleep(30)
else:
    raise TimeoutError(f"{INDEX} not ready after 2 hours: {st}")
print("index", INDEX, "ready:", st.indexed_row_count, "of", want, "chunks")
