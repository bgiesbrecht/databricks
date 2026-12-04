# Databricks notebook source
# MAGIC %md
# MAGIC # 03 Chunks and the Vector Search index
# MAGIC
# MAGIC **What it does.** Cuts each document's text into chunks of about 300 words, then creates (or syncs) a Delta Sync
# MAGIC Vector Search index over them, with a managed embedding model, and waits until the index holds every chunk.
# MAGIC
# MAGIC **Reads.** `parsed_text` and `documents`.
# MAGIC
# MAGIC **Writes.** The table `chunks` (change data feed on, so the index follows it) and the index
# MAGIC `<catalog>.<schema>.doc_chunks_idx` (or the `vs_index` widget's name) on the `vs_endpoint` endpoint. If the endpoint
# MAGIC does not exist, this notebook creates it: the one object it makes outside the schema.
# MAGIC
# MAGIC **Costs.** The embedding model embeds each chunk once: 3,018 chunks for all documents. On an existing endpoint this
# MAGIC took 1.5 minutes for a new index of 290 chunks and 3 minutes to sync it to all 3,018; a new endpoint takes up to
# MAGIC 20 minutes more. A synced index re-embeds only the chunks that changed.

# COMMAND ----------

dbutils.widgets.text("catalog", "main", "catalog")
dbutils.widgets.text("schema", "prograph_search", "schema")
dbutils.widgets.text("volume", "kit", "volume")
dbutils.widgets.text("tpch", "samples.tpch_sf100", "TPC-H SF100 schema")
dbutils.widgets.text("warehouse_id", "", "serverless SQL warehouse id")
dbutils.widgets.text("vs_endpoint", "prograph_search_vs", "Vector Search endpoint")
dbutils.widgets.text("vs_index", "", "Vector Search index (empty: <catalog>.<schema>.doc_chunks_idx)")
dbutils.widgets.text("embedding_endpoint", "databricks-gte-large-en", "embedding endpoint")

CATALOG, SCHEMA = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
A = {"catalog": CATALOG, "schema": SCHEMA}
ENDPOINT = dbutils.widgets.get("vs_endpoint")
INDEX = dbutils.widgets.get("vs_index") or f"{CATALOG}.{SCHEMA}.doc_chunks_idx"

# COMMAND ----------

# MAGIC %md
# MAGIC ## The chunks
# MAGIC
# MAGIC The table is merged, not replaced, so that the index's change feed sees only the chunks that changed: a rerun
# MAGIC over the same text changes nothing, and a new selection of documents adds and removes chunks.

# COMMAND ----------

spark.sql("""
CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :schema || '.chunks')
  (chunk_id STRING, doc_id STRING, type STRING, chunk_no INT, text STRING)
TBLPROPERTIES (delta.enableChangeDataFeed = true)""", args=A)

spark.sql(r"""
CREATE OR REPLACE TEMPORARY VIEW new_chunks AS
SELECT concat(w.doc_id, '#', CAST(i AS STRING)) AS chunk_id, w.doc_id, d.type, i AS chunk_no,
       array_join(slice(w.words, i * 300 + 1, 300), ' ') AS text
FROM (SELECT doc_id, split(trim(regexp_replace(text, '\\s+', ' ')), ' ') AS words
      FROM IDENTIFIER(:catalog || '.' || :schema || '.parsed_text')) w
JOIN IDENTIFIER(:catalog || '.' || :schema || '.documents') d ON d.doc_id = w.doc_id
LATERAL VIEW explode(sequence(0, CAST(ceil(size(w.words) / 300.0) AS INT) - 1)) s AS i""", args=A)

display(spark.sql("""
MERGE INTO IDENTIFIER(:catalog || '.' || :schema || '.chunks') t USING new_chunks s ON t.chunk_id = s.chunk_id
WHEN MATCHED AND (t.text <> s.text OR t.doc_id <> s.doc_id OR t.type <> s.type OR t.chunk_no <> s.chunk_no)
  THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE THEN DELETE""", args=A))

display(spark.sql("""SELECT type, count(DISTINCT doc_id) AS docs, count(*) AS chunks
FROM IDENTIFIER(:catalog || '.' || :schema || '.chunks') GROUP BY type ORDER BY type""", args=A))

# COMMAND ----------

# MAGIC %md
# MAGIC ## The index

# COMMAND ----------

import time
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.vectorsearch import (DeltaSyncVectorIndexSpecRequest, EmbeddingSourceColumn, EndpointType,
                                                  PipelineType, VectorIndexType)

w = WorkspaceClient()
if ENDPOINT not in [e.name for e in w.vector_search_endpoints.list_endpoints()]:
    print("creating the endpoint", ENDPOINT)
    w.vector_search_endpoints.create_endpoint_and_wait(name=ENDPOINT, endpoint_type=EndpointType.STANDARD)
print("endpoint", ENDPOINT, "online")

if INDEX not in [i.name for i in w.vector_search_indexes.list_indexes(endpoint_name=ENDPOINT)]:
    w.vector_search_indexes.create_index(
        name=INDEX, endpoint_name=ENDPOINT, primary_key="chunk_id", index_type=VectorIndexType.DELTA_SYNC,
        delta_sync_index_spec=DeltaSyncVectorIndexSpecRequest(
            source_table=f"{CATALOG}.{SCHEMA}.chunks", pipeline_type=PipelineType.TRIGGERED,
            embedding_source_columns=[EmbeddingSourceColumn(
                name="text", embedding_model_endpoint_name=dbutils.widgets.get("embedding_endpoint"))]))
    print("creating the index", INDEX)
else:
    for _ in range(60):  # a sync already running must finish first
        try:
            w.vector_search_indexes.sync_index(index_name=INDEX)
            break
        except Exception as e:
            if "already" not in str(e).lower() and "in progress" not in str(e).lower():
                raise
            time.sleep(30)
    print("syncing the index", INDEX)

# COMMAND ----------

want = spark.table(f"{CATALOG}.{SCHEMA}.chunks").count()
started = time.time()
while True:
    try:
        st = w.vector_search_indexes.get_index(INDEX).status
    except Exception as e:  # a new index can take a moment to be listed
        print("waiting for", INDEX, type(e).__name__)
        time.sleep(30)
        continue
    if st.ready and (st.indexed_row_count or 0) == want:
        break
    if time.time() - started > 2 * 3600:
        raise TimeoutError(f"{INDEX} not ready after 2 hours: {st.message}")
    print(time.strftime("%H:%M:%S"), "indexed", st.indexed_row_count, "of", want, "|", (st.message or "")[:120])
    time.sleep(30)
print("index", INDEX, "ready:", st.indexed_row_count, "of", want, "chunks")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check: the index holds every chunk, and finds the Hamburg strike

# COMMAND ----------

assert st.indexed_row_count == want
hits = w.vector_search_indexes.query_index(index_name=INDEX, columns=["chunk_id", "doc_id", "type"],
                                           query_text="dock strike in Hamburg", num_results=5)
rows = [r[:3] + [round(r[-1], 3)] for r in hits.result.data_array]
display(spark.createDataFrame(rows, "chunk_id STRING, doc_id STRING, type STRING, score DOUBLE"))
print(f"{want} chunks indexed in {INDEX}. The top 5 for 'dock strike in Hamburg' come from",
      sorted({r[1] for r in rows}), "\nNext, 04_extract_fields")
