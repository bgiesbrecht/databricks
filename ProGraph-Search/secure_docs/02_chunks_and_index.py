# Databricks notebook source
# MAGIC %md
# MAGIC # 02 Chunks: labelled, embedded chunks (and, optionally, Vector Search indexes)
# MAGIC
# MAGIC 1. Splits each document's text into overlapping chunks (`CHUNK_WORDS`, `CHUNK_OVERLAP` in `_config`) in `chunks`.
# MAGIC 2. Labels each chunk with its document's level and categories, **raised** by any `CHUNK_MARKINGS` found in the
# MAGIC    chunk and by `chunk_labels.csv`, if present in the landing volume. A chunk is never less restricted than its
# MAGIC    document.
# MAGIC 3. Embeds each new or changed chunk (`ai_query` on the pay-per-token `EMBEDDING_ENDPOINT`) into `chunks.embedding`.
# MAGIC 4. `SEARCH_BACKEND = "vector_search"` only: copies each level's vectors into `chunks_<level>`, feeding the index
# MAGIC    `chunks_<level>_idx`.
# MAGIC
# MAGIC Reruns merge, so only changed chunks are re-embedded.
# MAGIC
# MAGIC **Search.** The default, `"sql"`, needs no index: `secure_search` (in `_config`) scores every chunk the reader may
# MAGIC see with `vector_cosine_similarity`, blended with keyword matches, in one statement over `chunks`, so the row
# MAGIC filter applies. Run it on Lakehouse RT for speed (about 0.2 s over a million chunks). With `"vector_search"`, each
# MAGIC index holds only an opaque `vec_id` and the vector, because an index returns what it stores to anyone with SELECT
# MAGIC on it; a hit's text still comes only through `chunks`.

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

display(build_chunks())
display(spark.sql(f"""SELECT doc_level, level AS chunk_level, count(*) AS chunks, count(DISTINCT doc_id) AS docs
FROM {S}.chunks GROUP BY ALL ORDER BY doc_level, chunk_level"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check: no chunk is less restricted than its document

# COMMAND ----------

rank_of = lambda c: "CASE " + " ".join(f"WHEN {c} = '{l}' THEN {r}" for l, r in RANK.items()) + " END"
weaker = spark.sql(f"""SELECT c.chunk_id, c.level, d.level AS doc_level FROM {S}.chunks c JOIN {S}.doc_files d USING (doc_id)
WHERE {rank_of('c.level')} < {rank_of('d.level')} OR size(array_except(d.categories, c.categories)) > 0""")
assert weaker.count() == 0, weaker.limit(20).toPandas()
missing = spark.sql(f"SELECT doc_id FROM {S}.parsed_text WHERE length(text) > 0 EXCEPT SELECT doc_id FROM {S}.chunks")
assert missing.count() == 0, missing.limit(20).toPandas()

# COMMAND ----------

# MAGIC %md
# MAGIC ## The indexes (vector_search only), and a search

# COMMAND ----------

sync_indexes()
res, note = secure_search("late delivery complaint", k=5)
print(note)
display(res)
print("Next, 03_extract_fields")
