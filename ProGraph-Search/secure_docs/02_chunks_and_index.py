# Databricks notebook source
# MAGIC %md
# MAGIC # 02 Chunks and indexes: labelled chunks, one Vector Search index per level
# MAGIC
# MAGIC 1. Splits each document's text into overlapping chunks (`CHUNK_WORDS`, `CHUNK_OVERLAP` in `_config`) in `chunks`.
# MAGIC 2. Labels each chunk with its document's level and categories, **raised** by any `CHUNK_MARKINGS` found in the
# MAGIC    chunk and by `chunk_labels.csv`, if present in the landing volume. A chunk is never less restricted than its
# MAGIC    document.
# MAGIC 3. Embeds each new or changed chunk (`ai_query` on `EMBEDDING_ENDPOINT`), and copies each level's vectors into
# MAGIC    `chunks_<level>`, which feeds the index `chunks_<level>_idx`.
# MAGIC
# MAGIC Reruns merge, so only changed chunks are re-embedded.
# MAGIC
# MAGIC **Why the indexes hold no text.** An index returns whatever it stores to anyone with SELECT on it, and its grant is
# MAGIC per level only. So each index holds just an opaque `vec_id` (a hash of the chunk id) and the vector. A search
# MAGIC returns ids, and the text comes only from `chunks`, whose row filter (04) applies the levels, categories and custom
# MAGIC rules. `secure_search` in `_config` does both steps.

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
# MAGIC ## The indexes

# COMMAND ----------

sync_indexes()
print("Next, 03_extract_fields")
