# Databricks notebook source
# MAGIC %md
# MAGIC # 00 Labels from a folder (optional): reuse documents already in a volume
# MAGIC
# MAGIC For documents that are already in a volume, for example the 3,000 from the earlier ProGraph-Search kit in
# MAGIC `/Volumes/<catalog>/<schema>/kit/docs/<type>/<doc_id>.<ext>`. This notebook:
# MAGIC
# MAGIC 1. creates the schema and the landing volume, if missing;
# MAGIC 2. copies every file under `SOURCE_DIR` into `<landing>/files/`, keeping the folder layout (`copy_file`, which
# MAGIC    skips files already there);
# MAGIC 3. writes `<landing>/labels.csv`: `type` from the first folder, `doc_id` from the file name, and the level and
# MAGIC    categories from `RULE`.
# MAGIC
# MAGIC **Check `labels.csv` before running 01** (download it, edit it, upload it again). It does not overwrite an
# MAGIC existing `labels.csv` unless `OVERWRITE = True`.
# MAGIC
# MAGIC | `RULE` | Levels |
# MAGIC |---|---|
# MAGIC | `"prograph_demo"` | for the earlier ProGraph-Search demo documents only: the same 150 CUI documents as before, the 8 that demo picked by hand (a news item about a port strike and the order documents it affects) as `cui_specified` with `PRVCY`, the 142 picked by hash as `cui_basic`; the rest `public`. On other documents the hand-picked ids simply match nothing |
# MAGIC | `"all_public"` | every document `public`, to edit by hand |

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

SOURCE_DIR = f"/Volumes/{CATALOG}/prograph_search/kit/docs"   # where the documents are now (the earlier kit: <catalog>.prograph_search, volume kit)
RULE = "prograph_demo"
OVERWRITE = False

# COMMAND ----------

import os

assert RULE in ("prograph_demo", "all_public"), RULE
assert os.path.isdir(SOURCE_DIR), f"{SOURCE_DIR} not found: set SOURCE_DIR to the folder holding the documents"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {S}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {S}.{LANDING}")
if os.path.exists(f"{LANDING_DIR}/labels.csv") and not OVERWRITE:
    raise FileExistsError(f"{LANDING_DIR}/labels.csv exists; set OVERWRITE = True to replace it")

exts = ", ".join(sql_str(e) for e in PARSE_EXT + TEXT_EXT)
spark.sql(rf"""
CREATE OR REPLACE TEMPORARY VIEW src AS
SELECT replace(path, 'dbfs:', '') AS src_path,
       substring(replace(path, 'dbfs:', ''), length('{SOURCE_DIR}/') + 1) AS rel,
       regexp_extract(path, '([^/]+?)(\\.[^./]+)?$', 1) AS doc_id
FROM read_files('{SOURCE_DIR}/', format => 'binaryFile', recursiveFileLookup => true)
WHERE lower(regexp_extract(path, '\\.([A-Za-z0-9]+)$', 1)) IN ({exts})""")
n = spark.table("src").count()
print(n, "documents under", SOURCE_DIR)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Copy into landing, and the labels

# COMMAND ----------

# collect() so every copy runs: a count over the result could let the optimizer skip the copies it does not need
copied = spark.sql(f"""SELECT copy_file(to_file(src_path), destination => '{LANDING_DIR}/files/' || rel,
                                 if_file_exists => 'skip').uri AS uri FROM src""").collect()
print(len(copied), "files in", f"{LANDING_DIR}/files/")

# The earlier demo's hand-picked CUI documents (its 09_security); only meaningful for those 3,000 documents.
HAND = ["news_item-001", "recall_notice-006", "customer_po-123", "invoice-123", "order_ack-123",
        "invoice-045", "order_ack-045", "edi_810-039"]
if RULE == "prograph_demo":
    # The earlier kit's rule (09_security): the hand-picked eight, then the first 142 others by sha2('cui:' || doc_id).
    hand = "(" + ", ".join(sql_str(d) for d in HAND) + ")"
    labels = spark.sql(f"""
    WITH hashed AS (SELECT doc_id FROM src WHERE doc_id NOT IN {hand}
                    ORDER BY sha2(concat('cui:', doc_id), 256), doc_id LIMIT 142)
    SELECT rel AS path,
           CASE WHEN doc_id IN {hand} THEN 'cui_specified' WHEN doc_id IN (SELECT doc_id FROM hashed) THEN 'cui_basic'
                ELSE 'public' END AS level,
           CASE WHEN doc_id IN {hand} THEN 'PRVCY' ELSE '' END AS categories,
           CASE WHEN rel LIKE '%/%' THEN split(rel, '/')[0] ELSE 'document' END AS type,
           doc_id
    FROM src ORDER BY path""")
else:
    labels = spark.sql("""SELECT rel AS path, 'public' AS level, '' AS categories,
                          CASE WHEN rel LIKE '%/%' THEN split(rel, '/')[0] ELSE 'document' END AS type, doc_id
                          FROM src ORDER BY path""")

pdf = labels.toPandas()
unknown = sorted(set(pdf.level) - set(RANK))
assert not unknown, f"RULE produced levels not in LEVELS: {unknown}"
assert not pdf.doc_id.duplicated().any(), pdf[pdf.doc_id.duplicated(keep=False)].head(20)
pdf.to_csv(f"{LANDING_DIR}/labels.csv", index=False)
print(f"wrote {LANDING_DIR}/labels.csv:", len(pdf), "documents")
display(labels.groupBy("level", "categories").count().orderBy("level"))
display(labels.groupBy("type").count().orderBy("type"))
print("Check labels.csv, then run 01_load_and_parse")
