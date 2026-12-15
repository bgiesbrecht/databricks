# Databricks notebook source
# MAGIC %md
# MAGIC # 01 Load and parse: files into per-level volumes, a FILE table, and their text
# MAGIC
# MAGIC 1. Creates the schema, the landing volume and one volume per level (from `_config`), if missing.
# MAGIC 2. Reads `labels.csv` from the landing volume and checks it against the files.
# MAGIC 3. Copies each **new** document into its level's volume (`copy_file`), and records it in `doc_files` with a
# MAGIC    `FILE EXTERNAL` reference, its level and categories.
# MAGIC 4. Parses the new documents into `parsed_text`: `ai_parse_document` for PDF, Office and image files, and the
# MAGIC    UTF-8 text for text files.
# MAGIC
# MAGIC Rerunning adds documents that are new in `labels.csv` and leaves loaded ones alone. **To change a loaded
# MAGIC document's level or categories, use 05_reclassify.** This step only reports the difference.
# MAGIC
# MAGIC **labels.csv** (header row required):
# MAGIC
# MAGIC | column | required | meaning |
# MAGIC |---|---|---|
# MAGIC | `path` | yes | the file's path under `<landing>/files/`, for example `invoices/inv-001.pdf` |
# MAGIC | `level` | yes | one of the levels in `_config` |
# MAGIC | `categories` | no | separated by `;`, for example `PRVCY;PROPIN` |
# MAGIC | `type` | no | the document type, which chooses the fields in 03 (default `document`) |
# MAGIC | `doc_id` | no | default: the file name without its extension; must be unique |

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {S} COMMENT 'Secure document search: files, labels, chunks, indexes'")
for v in [LANDING] + [l["volume"] for l in LEVELS]:
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {S}.{v}")

import os
if not os.path.exists(f"{LANDING_DIR}/labels.csv") or not os.path.isdir(f"{LANDING_DIR}/files"):
    raise FileNotFoundError(f"Upload the documents to {LANDING_DIR}/files/ and labels.csv to {LANDING_DIR}/labels.csv "
                            "(Catalog Explorer, the volume, Upload to this volume), then run this notebook again.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## labels.csv, checked

# COMMAND ----------

ext_case = lambda col: f"lower(regexp_extract({col}, '\\\\.([A-Za-z0-9]+)$', 1))"
spark.sql(rf"""
CREATE OR REPLACE TEMPORARY VIEW labels AS
SELECT trim(path) AS path,
       coalesce(nullif(trim(doc_id), ''), regexp_extract(trim(path), '([^/]+?)(\\.[^./]+)?$', 1)) AS doc_id,
       lower(trim(level)) AS level,
       array_sort(array_distinct(filter(transform(split(coalesce(categories, ''), '[;,|]'), t -> upper(trim(t))), t -> t <> ''))) AS categories,
       coalesce(nullif(trim(type), ''), 'document') AS type
FROM read_files('{LANDING_DIR}/labels.csv', format => 'csv', header => true,
                schema => 'path STRING, level STRING, categories STRING, type STRING, doc_id STRING')
WHERE trim(coalesce(path, '')) <> ''""")

def walk(d):
    for f in dbutils.fs.ls(d):
        yield from (walk(f.path) if f.isDir() else [f.path])
on_disk = {p.replace("dbfs:", "").split(f"{LANDING_DIR}/files/", 1)[1] for p in walk(f"{LANDING_DIR}/files/")}
lab = spark.table("labels").toPandas()
problems = []
problems += [f"unknown level {r.level!r} for {r.path}" for r in lab.itertuples() if r.level not in RANK]
problems += [f"no such file: {p}" for p in sorted(set(lab.path) - on_disk)]
problems += [f"duplicate doc_id {d}" for d in lab.doc_id[lab.doc_id.duplicated()].unique()]
unknown_ext = sorted({p.rsplit('.', 1)[-1].lower() for p in lab.path} - set(PARSE_EXT) - set(TEXT_EXT))
problems += [f"file type not handled: .{e} (add it to PARSE_EXT or TEXT_EXT in _config)" for e in unknown_ext]
unlabelled = sorted(on_disk - set(lab.path))
if unlabelled:
    print(f"{len(unlabelled)} files in landing have no label and are skipped, for example {unlabelled[:5]}")
assert not problems, "labels.csv problems:\n  " + "\n  ".join(problems[:50])
print(len(lab), "labelled documents:", lab.groupby("level").size().to_dict())

# COMMAND ----------

# MAGIC %md
# MAGIC ## New documents into their level's volume, and `doc_files`

# COMMAND ----------

spark.sql(f"""CREATE TABLE IF NOT EXISTS {S}.doc_files (
  doc_id STRING NOT NULL, type STRING, level STRING NOT NULL, categories ARRAY<STRING>, source_path STRING,
  f FILE EXTERNAL, loaded_at TIMESTAMP, label_changed_at TIMESTAMP)
COMMENT 'One row per document: its labels and a FILE reference into the volume of its level'""")

spark.sql(f"""CREATE OR REPLACE TEMPORARY VIEW new_docs AS
SELECT l.* FROM labels l LEFT ANTI JOIN {S}.doc_files d ON d.doc_id = l.doc_id""")
n_new = spark.table("new_docs").count()

# Destination: <level volume>/<path under files/>. copy_file keeps the bytes and the checksum (ETag); 'skip' makes a
# rerun after a partial failure safe.
dest = "CASE " + " ".join(f"WHEN level = '{l}' THEN '{VOL[l]}/' || path" for l in RANK) + " END"
spark.sql(f"""
INSERT INTO {S}.doc_files
SELECT doc_id, type, level, categories, '{LANDING_DIR}/files/' || path,
       copy_file(to_file('{LANDING_DIR}/files/' || path), destination => {dest}, if_file_exists => 'skip'),
       current_timestamp(), NULL
FROM new_docs""")
print(n_new, "new documents loaded")

# Labels that differ from what is loaded: 05_reclassify applies them.
changed = spark.sql(f"""SELECT l.doc_id, d.level AS loaded_level, l.level AS csv_level, d.categories AS loaded_categories,
       l.categories AS csv_categories
FROM labels l JOIN {S}.doc_files d USING (doc_id) WHERE d.level <> l.level OR d.categories <> l.categories""")
if changed.count():
    print(changed.count(), "documents have different labels in labels.csv. Run 05_reclassify to apply them:")
    display(changed)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parse the new documents

# COMMAND ----------

spark.sql(f"""CREATE TABLE IF NOT EXISTS {S}.parsed_text (doc_id STRING, level STRING, categories ARRAY<STRING>,
  text STRING, via STRING, checksum STRING, parsed_at TIMESTAMP)""")

ext = ext_case("f.uri")
todo = f"""SELECT d.* FROM {S}.doc_files d LEFT ANTI JOIN {S}.parsed_text p USING (doc_id)"""
# The parsed form's elements, joined in reading order. to_json and from_json read the output whether the runtime
# returns a VARIANT or a STRUCT.
spark.sql(f"""
INSERT INTO {S}.parsed_text
SELECT doc_id, level, categories,
       array_join(transform(from_json(to_json(ai_parse_document(f)),
                            'struct<document:struct<elements:array<struct<content:string>>>>').document.elements,
                            e -> e.content), '\\n\\n'),
       'ai_parse_document', f.checksum, current_timestamp()
FROM ({todo}) WHERE {ext} IN ({", ".join(sql_str(e) for e in PARSE_EXT)})""")
spark.sql(rf"""
INSERT INTO {S}.parsed_text
SELECT doc_id, level, categories,
       CASE WHEN {ext} IN ('html', 'htm') THEN regexp_replace(regexp_replace(CAST(f AS STRING), '(?s)<(script|style)[^>]*>.*?</\\1>', ' '), '<[^>]+>', ' ')
            ELSE CAST(f AS STRING) END,
       'text', f.checksum, current_timestamp()
FROM ({todo}) WHERE {ext} IN ({", ".join(sql_str(e) for e in TEXT_EXT)})""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check: every document has a file in its level's volume, and text

# COMMAND ----------

check = spark.sql(f"""
SELECT d.level, count(*) AS docs,
       count_if(d.f.uri LIKE '%' || CASE {" ".join(f"WHEN d.level = '{l}' THEN '{VOL[l]}/'" for l in RANK)} END || '%') AS in_its_volume,
       count(p.doc_id) AS parsed, count_if(length(p.text) < 20) AS nearly_empty
FROM {S}.doc_files d LEFT JOIN {S}.parsed_text p USING (doc_id) GROUP BY d.level ORDER BY d.level""").toPandas()
display(check)
assert (check.in_its_volume == check.docs).all() and (check.parsed == check.docs).all(), check
if check.nearly_empty.sum():
    print("Nearly empty text (scanned images without text, or parse problems):")
    display(spark.sql(f"SELECT doc_id, via, length(text) AS chars FROM {S}.parsed_text WHERE length(text) < 20"))
print("Next, 02_chunks_and_index")
