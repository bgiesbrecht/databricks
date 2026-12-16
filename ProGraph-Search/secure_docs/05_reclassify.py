# Databricks notebook source
# MAGIC %md
# MAGIC # 05 Reclassify: change a document's level or categories, in either direction
# MAGIC
# MAGIC The new labels come from `labels.csv` (every loaded document whose labels there differ from `doc_files`), plus
# MAGIC any listed in `CHANGES` below. For each document:
# MAGIC
# MAGIC 1. **level changes the volume:** `copy_file` into the new level's volume; check the copy's checksum matches;
# MAGIC 2. update the labels (and the FILE reference) in `doc_files`, `parsed_text` and `doc_fields`;
# MAGIC 3. **only then** delete the old copy, so a failure never leaves a reference to a missing file;
# MAGIC 4. log it in `reclass_log`.
# MAGIC
# MAGIC Then the documents' chunks are relabelled. With the sql search backend that is all: search reads `chunks`. With
# MAGIC vector_search, the chunks also move between the `chunks_<level>` tables and the indexes are synced.

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

# Extra changes not in labels.csv: (doc_id, new level, [categories], reason). Note: labels.csv wins on the next run
# unless you also change it there.
CHANGES = [
    # ("news_item-001", "public", [], "released 2026-12-15"),
]
REASON = "labels.csv"

# COMMAND ----------

import os
from datetime import datetime, timezone

spark.sql(f"""CREATE TABLE IF NOT EXISTS {S}.reclass_log (doc_id STRING, from_level STRING, to_level STRING,
  from_categories ARRAY<STRING>, to_categories ARRAY<STRING>, old_uri STRING, new_uri STRING, checksum STRING,
  reason STRING, by STRING, at TIMESTAMP)""")

csv = f"{LANDING_DIR}/labels.csv"
spark.sql(rf"""CREATE OR REPLACE TEMPORARY VIEW csv_labels AS
SELECT coalesce(nullif(trim(doc_id), ''), regexp_extract(trim(path), '([^/]+?)(\\.[^./]+)?$', 1)) AS doc_id,
       lower(trim(level)) AS level,
       array_sort(array_distinct(filter(transform(split(coalesce(categories, ''), '[;,|]'), t -> upper(trim(t))), t -> t <> ''))) AS categories
FROM read_files('{csv}', format => 'csv', header => true, schema => 'path STRING, level STRING, categories STRING, type STRING, doc_id STRING')
WHERE trim(coalesce(path, '')) <> ''""")
todo = {r.doc_id: (r.level, list(r.categories), REASON) for r in spark.sql(f"""
  SELECT c.* FROM csv_labels c JOIN {S}.doc_files d USING (doc_id) WHERE c.level <> d.level OR c.categories <> d.categories""").collect()}
for d, lvl, cats, why in CHANGES:
    todo[d] = (lvl, parse_categories(";".join(cats)), why)
bad = [f"{d}: unknown level {v[0]!r}" for d, v in todo.items() if v[0] not in RANK]
assert not bad, bad
print(len(todo), "documents to reclassify")

# COMMAND ----------

def reclassify(doc_id, level, categories, reason):
    cur = spark.sql(f"SELECT level, categories, f.uri AS uri, f.checksum AS checksum FROM {S}.doc_files WHERE doc_id = :d",
                    args={"d": doc_id}).first()
    if cur is None:
        raise ValueError(f"{doc_id} is not loaded (or the pipeline cannot see it: check its clearance row)")
    old_uri = cur.uri.replace("dbfs:", "")
    new_uri = old_uri
    if VOL[level] != VOL[cur.level]:
        new_uri = VOL[level] + old_uri[len(VOL[cur.level]):]
        # 1. copy, and check the copy before anything points at it. 'overwrite' makes a retry after a failed step safe.
        ck = spark.sql("SELECT copy_file(to_file(:o), destination => :n, if_file_exists => 'overwrite').checksum AS ck",
                       args={"o": old_uri, "n": new_uri}).first().ck
        # copy_file and to_file write the same ETag with and without quotes: compare without them
        norm = lambda c: (c or "").replace('"', "")
        assert norm(ck) == norm(cur.checksum), f"{doc_id}: checksum of the copy {ck} differs from {cur.checksum}; nothing changed"
    # 2. the labels and the reference. The WHERE reads only doc_id: never the FILE column.
    a = {"d": doc_id, "l": level, "n": new_uri}
    cats = sql_arr(categories)
    spark.sql(f"""UPDATE {S}.doc_files SET level = :l, categories = {cats}, f = to_file(:n),
                  label_changed_at = current_timestamp() WHERE doc_id = :d""", args=a)
    for t in ("parsed_text", "doc_fields"):
        spark.sql(f"UPDATE {S}.{t} SET level = :l, categories = {cats} WHERE doc_id = :d", args={"d": doc_id, "l": level})
    # 3. the old copy goes only now
    if new_uri != old_uri:
        os.remove(old_uri)
    spark.sql(f"""INSERT INTO {S}.reclass_log SELECT :d, :fl, :l, {sql_arr(list(cur.categories))}, {cats}, :o, :n, :ck, :r,
                  current_user(), current_timestamp()""",
              args={"d": doc_id, "fl": cur.level, "l": level, "o": old_uri, "n": new_uri,
                    "ck": cur.checksum, "r": reason})
    return cur.level, old_uri, new_uri


done = []
for d, (lvl, cats, why) in sorted(todo.items()):
    frm, o, n = reclassify(d, lvl, cats, why)
    done.append(d)
    print(f"{d}: {frm} -> {lvl} {cats}" + (f"  (file moved to {n})" if n != o else "  (same volume)"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Chunks follow, and the indexes

# COMMAND ----------

if done:
    display(build_chunks(done))
    sync_indexes()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check: each file is in its level's volume, old copies are gone, chunks moved

# COMMAND ----------

if done:
    ids = "(" + ", ".join(sql_str(d) for d in done) + ")"
    vol_case = "CASE " + " ".join(f"WHEN d.level = '{l}' THEN '{VOL[l]}/'" for l in RANK) + " END"
    chk = spark.sql(f"""
    SELECT d.doc_id, d.level, d.f.uri LIKE '%' || {vol_case} || '%' AS in_its_volume,
           try_to_file(g.old_uri) IS NULL OR g.old_uri = g.new_uri AS old_copy_gone,
           count_if(c.doc_level <> d.level) AS stale_chunks
    FROM {S}.doc_files d LEFT JOIN {S}.chunks c USING (doc_id) JOIN (SELECT doc_id, max_by(old_uri, at) AS old_uri, max_by(new_uri, at) AS new_uri
                               FROM {S}.reclass_log GROUP BY doc_id) g USING (doc_id)
    WHERE d.doc_id IN {ids} GROUP BY d.doc_id, d.level, d.f.uri, g.old_uri, g.new_uri""").toPandas()
    display(chk)
    assert chk.in_its_volume.all() and chk.old_copy_gone.all() and (chk.stale_chunks == 0).all(), chk
    for l in (LEVELS if SEARCH_BACKEND == "vector_search" else []):  # each moved chunk is in exactly its level's table
        n = spark.sql(f"""SELECT count(*) FROM {idx_table(l['level'])} t JOIN {S}.chunks c USING (vec_id)
                          WHERE c.doc_id IN {ids} AND c.level <> '{l['level']}'""").first()[0]
        assert n == 0, f"{n} chunks of the moved documents are still in {idx_table(l['level'])}"
display(spark.sql(f"SELECT * FROM {S}.reclass_log ORDER BY at DESC LIMIT 50"))
