# Databricks notebook source
# MAGIC %md
# MAGIC # 05 Reclassify: change a document's level or categories, in either direction
# MAGIC
# MAGIC The new labels come from `labels.csv` (every loaded document whose labels there differ from `doc_files`), plus
# MAGIC any listed in `CHANGES` below. Three phases, with `reclass_log` as a journal, so that rerunning after a failure at
# MAGIC any point finishes the job:
# MAGIC
# MAGIC 1. **Per document.** If the level changes the volume, `copy_file` into the new level's volume and check the copy
# MAGIC    (size and ETag re-read from both files; contents hashed if the ETags differ). Journal it (`status = 'copied'`).
# MAGIC    Then the labels: `parsed_text` and `doc_fields` first, then `doc_files` (labels and the FILE reference).
# MAGIC 2. **Chunks.** Relabel the chunks of those documents, and of any document whose chunks are behind its labels
# MAGIC    (a failed earlier run). With vector_search, they also move between indexes.
# MAGIC 3. **Old copies.** Delete each journaled old copy whose document now points at the new one, then mark it `done`.
# MAGIC    A copy is deleted only once nothing refers to it.
# MAGIC
# MAGIC Until phase 3 finishes, a moved document's old copy still exists in the old volume, readable by that volume's
# MAGIC readers. Rerun this notebook until it reports nothing pending.

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

# Extra changes not in labels.csv: (doc_id, new level, [categories], reason). labels.csv wins on the next run unless
# you change it there too, so prefer editing labels.csv.
CHANGES = [
    # ("news_item-001", "public", [], "released 2026-12-15"),
]
REASON = "labels.csv"

# COMMAND ----------

import os

spark.sql(f"""CREATE TABLE IF NOT EXISTS {S}.reclass_log (doc_id STRING, from_level STRING, to_level STRING,
  from_categories ARRAY<STRING>, to_categories ARRAY<STRING>, old_uri STRING, new_uri STRING, checksum STRING,
  reason STRING, by STRING, at TIMESTAMP, status STRING)""")
if "status" not in spark.table(f"{S}.reclass_log").columns:   # a log made by an earlier version
    spark.sql(f"ALTER TABLE {S}.reclass_log ADD COLUMNS (status STRING)")
    spark.sql(f"UPDATE {S}.reclass_log SET status = 'done' WHERE status IS NULL")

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

# MAGIC %md
# MAGIC ## Phase 1: copy, check, journal, relabel

# COMMAND ----------

norm = lambda c: (c or "").replace('"', "")   # copy_file quotes the ETag; to_file does not


def check_copy(doc_id, old_uri, new_uri):
    """Re-reads both files. Same size and ETag, or (multipart ETags are not content hashes) the same SHA-256."""
    r = spark.sql("""SELECT to_file(:o).size AS os, to_file(:n).size AS ns, to_file(:o).checksum AS oc,
                            to_file(:n).checksum AS nc""", args={"o": old_uri, "n": new_uri}).first()
    if r.os != r.ns:
        raise AssertionError(f"{doc_id}: the copy is {r.ns} bytes, the original {r.os}; nothing changed")
    if norm(r.oc) == norm(r.nc):
        return norm(r.nc)
    h = spark.sql("""SELECT sha2(CAST(to_file(:o) AS BINARY), 256) AS oh, sha2(CAST(to_file(:n) AS BINARY), 256) AS nh""",
                  args={"o": old_uri, "n": new_uri}).first()
    if h.oh != h.nh:
        raise AssertionError(f"{doc_id}: the copy's contents differ from the original's; nothing changed")
    return "SHA256:" + h.nh


def relabel(doc_id, level, categories, reason):
    cur = spark.sql(f"SELECT level, categories, f.uri AS uri FROM {S}.doc_files WHERE doc_id = :d", args={"d": doc_id}).first()
    if cur is None:
        raise ValueError(f"{doc_id} is not loaded (or the pipeline cannot see it: check its clearance row)")
    old_uri = cur.uri.replace("dbfs:", "")
    new_uri, ck = old_uri, None
    if VOL[level] != VOL[cur.level]:
        new_uri = VOL[level] + old_uri[len(VOL[cur.level]):]
        # 'overwrite' makes a retry after a failed step safe
        copy_files(f"SELECT {sql_str(old_uri)} AS src, {sql_str(new_uri)} AS dst", if_exists="overwrite")
        ck = check_copy(doc_id, old_uri, new_uri)
    cats = sql_arr(categories)
    spark.sql(f"""INSERT INTO {S}.reclass_log SELECT :d, :fl, :l, {sql_arr(list(cur.categories))}, {cats}, :o, :n, :ck, :r,
                  current_user(), current_timestamp(), 'copied'""",
              args={"d": doc_id, "fl": cur.level, "l": level, "o": old_uri, "n": new_uri, "ck": ck, "r": reason})
    # The derived tables first, then doc_files. The WHERE clauses read only doc_id, never the FILE column.
    for t in [t for t in doc_tables() if t not in ("doc_files", "chunks")]:
        spark.sql(f"UPDATE {S}.{t} SET level = :l, categories = {cats} WHERE doc_id = :d", args={"d": doc_id, "l": level})
    spark.sql(f"""UPDATE {S}.doc_files SET level = :l, categories = {cats}, f = to_file(:n),
                  label_changed_at = current_timestamp() WHERE doc_id = :d""", args={"d": doc_id, "l": level, "n": new_uri})
    return cur.level, old_uri, new_uri


done = []
for d, (lvl, cats, why) in sorted(todo.items()):
    frm, o, n = relabel(d, lvl, cats, why)
    done.append(d)
    print(f"{d}: {frm} -> {lvl} {cats}" + (f"  (file copied to {n})" if n != o else "  (same volume)"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Phase 2: chunks, including any left behind by an earlier run

# COMMAND ----------

behind = [r.doc_id for r in spark.sql(f"""
  SELECT DISTINCT c.doc_id FROM {S}.chunks c JOIN {S}.doc_files d USING (doc_id)
  WHERE c.doc_level <> d.level OR size(array_except(d.categories, c.categories)) > 0
  UNION SELECT DISTINCT p.doc_id FROM {S}.parsed_text p JOIN {S}.doc_files d USING (doc_id)
  WHERE p.level <> d.level OR p.categories <> d.categories""").collect()]
fix = sorted(set(done) | set(behind))
leftover = [d for d in behind if d not in done]
if leftover:
    print(len(leftover), "documents' derived rows were behind their labels (an earlier run stopped):", leftover[:20])
if behind:
    for t in [t for t in doc_tables() if t not in ("doc_files", "chunks")]:
        spark.sql(f"""MERGE INTO {S}.{t} t USING (SELECT doc_id, level, categories FROM {S}.doc_files) d ON t.doc_id = d.doc_id
                      WHEN MATCHED AND (t.level <> d.level OR t.categories <> d.categories)
                      THEN UPDATE SET t.level = d.level, t.categories = d.categories""")
if fix:
    display(build_chunks(fix))
    sync_indexes()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Phase 3: delete old copies that nothing refers to

# COMMAND ----------

pending = spark.sql(f"""
  SELECT g.doc_id, g.old_uri, g.new_uri, d.f.uri AS cur_uri, g.at
  FROM {S}.reclass_log g JOIN {S}.doc_files d USING (doc_id) WHERE g.status = 'copied'""").collect()
for r in pending:
    cur = (r.cur_uri or "").replace("dbfs:", "")
    if r.old_uri == r.new_uri:
        status = "done"                      # same volume: nothing to delete
    elif cur == r.new_uri:
        if os.path.exists(r.old_uri):
            os.remove(r.old_uri)
        status = "done"
    elif cur == r.old_uri:
        status = "abandoned"                 # doc_files never switched: keep the old copy; relabel reruns the move
    else:
        status = "superseded"                # a later move replaced this one
    spark.sql(f"UPDATE {S}.reclass_log SET status = :s WHERE doc_id = :d AND at = :at AND status = 'copied'",
              args={"s": status, "d": r.doc_id, "at": r.at})
    print(f"{r.doc_id}: {status}" + (f" (deleted {r.old_uri})" if status == "done" and r.old_uri != r.new_uri else ""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check: files in their level's volume, no old copies left, chunks and derived rows up to date

# COMMAND ----------

vol_case = "CASE " + " ".join(f"WHEN d.level = '{l}' THEN '{VOL[l]}/'" for l in RANK) + " END"
misplaced = spark.sql(f"SELECT doc_id, level, f.uri FROM {S}.doc_files d WHERE NOT (d.f.uri LIKE '%' || {vol_case} || '%')").count()
# An old copy is left over if it still exists and is not the document's current file (a document can move back).
left = spark.sql(f"""SELECT g.doc_id, g.old_uri FROM {S}.reclass_log g JOIN {S}.doc_files d USING (doc_id)
                     WHERE g.status = 'done' AND g.old_uri <> g.new_uri
                       AND g.old_uri <> replace(d.f.uri, 'dbfs:', '') AND try_to_file(g.old_uri) IS NOT NULL""")
still_behind = spark.sql(f"""SELECT DISTINCT c.doc_id FROM {S}.chunks c JOIN {S}.doc_files d USING (doc_id)
                             WHERE c.doc_level <> d.level OR size(array_except(d.categories, c.categories)) > 0""").count()
n_pending = spark.sql(f"SELECT count(*) FROM {S}.reclass_log WHERE status = 'copied'").first()[0]
print(f"misplaced files {misplaced} | old copies left {left.count()} | documents with chunks behind {still_behind} | "
      f"moves pending {n_pending}")
assert misplaced == 0 and left.count() == 0 and still_behind == 0 and n_pending == 0, left.limit(20).toPandas()
for l in (LEVELS if SEARCH_BACKEND == "vector_search" and fix else []):  # each chunk is in exactly its level's table
    ids = "(" + ", ".join(sql_str(d) for d in fix) + ")"
    n = spark.sql(f"""SELECT count(*) FROM {idx_table(l['level'])} t JOIN {S}.chunks c USING (vec_id)
                      WHERE c.doc_id IN {ids} AND c.level <> '{l['level']}'""").first()[0]
    assert n == 0, f"{n} chunks of the moved documents are still in {idx_table(l['level'])}"
display(spark.sql(f"SELECT * FROM {S}.reclass_log ORDER BY at DESC LIMIT 50"))
