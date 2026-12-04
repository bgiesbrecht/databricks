# Databricks notebook source
# MAGIC %md
# MAGIC # 01 Documents: the raw files on the Volume
# MAGIC
# MAGIC **What it does.** Puts the 3,000 document files on the Volume, one folder per document type, and loads the kit's
# MAGIC manifest of them. The files are PDFs (some scanned), Word documents, e-mails, web pages and EDI X12 messages,
# MAGIC written over TPC-H SF100: invoices, credit memos, EDI 810/856, complaints, news items, recall notices and 23 more
# MAGIC types. Their companies, people and brands are invented, and every email domain ends in `.example`.
# MAGIC
# MAGIC **Reads.** `docs.tgz` (133 MB): fetched from the `docs_url` widget (the kit's GitHub release) if the workspace can
# MAGIC reach it, or the copy you uploaded to `/Volumes/<catalog>/<schema>/<volume>/docs.tgz`. The manifest
# MAGIC (`data/documents.parquet`, `ground_truth`, `extraction_gold`, `fictional_manifest`) from the kit's `data/` folder.
# MAGIC
# MAGIC **Writes.** `/Volumes/<catalog>/<schema>/<volume>/docs/<type>/<doc_id>.<ext>`, and the tables `documents` (one row
# MAGIC per document: type, format, title, date, the TPC-H keys it was written about), `ground_truth` (the facts each
# MAGIC document states), `extraction_gold` (the field values each document prints) and `fictional_manifest` (the invented
# MAGIC companies and people).
# MAGIC
# MAGIC **Costs.** No model calls. A few minutes, mostly copying the files.
# MAGIC
# MAGIC **Upload by hand** where the workspace cannot reach GitHub: download `docs.tgz` from the release, upload it to
# MAGIC `/Volumes/<catalog>/<schema>/<volume>/` (Catalog Explorer, Upload to volume) and run this notebook. Do not unpack
# MAGIC it on a Mac and upload the folder: that adds `._*` files, which this notebook would skip anyway.

# COMMAND ----------

dbutils.widgets.text("catalog", "main", "catalog")
dbutils.widgets.text("schema", "prograph_search", "schema")
dbutils.widgets.text("volume", "kit", "volume")
dbutils.widgets.text("tpch", "samples.tpch_sf100", "TPC-H SF100 schema")
dbutils.widgets.text("warehouse_id", "", "serverless SQL warehouse id")
dbutils.widgets.text("docs_url", "https://github.com/bgiesbrecht/databricks/releases/download/prograph-search-675a293/docs.tgz",
                     "docs.tgz URL (empty: uploaded)")

CATALOG, SCHEMA, VOLUME = (dbutils.widgets.get(w) for w in ("catalog", "schema", "volume"))
A = {"catalog": CATALOG, "schema": SCHEMA}
VOL = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"

# COMMAND ----------

# MAGIC %md
# MAGIC ## The kit's tables from `data/`
# MAGIC
# MAGIC The kit's Parquet files sit in the bundle's `data/` folder beside `notebooks/`. They are copied to the Volume first,
# MAGIC so that Spark reads them with their types kept.

# COMMAND ----------

import os, shutil

DATA = os.path.abspath("../data")
STAGE = f"{VOL}/data"


def load_kit_table(name):
    """The kit's data/<name>.parquet as the table <catalog>.<schema>.<name>, replaced."""
    os.makedirs(STAGE, exist_ok=True)
    src = f"{DATA}/{name}.parquet"
    if os.path.exists(src):
        shutil.copy(src, f"{STAGE}/{name}.parquet")
    elif not os.path.exists(f"{STAGE}/{name}.parquet"):
        raise FileNotFoundError(f"{name}.parquet is in neither {DATA} nor {STAGE}: import the whole ProGraph-Search "
                                f"folder (notebooks/ beside data/), or upload data/ to {STAGE}")
    (spark.read.parquet(f"{STAGE}/{name}.parquet").write.mode("overwrite").option("overwriteSchema", "true")
     .saveAsTable(f"{CATALOG}.{SCHEMA}.{name}"))
    return spark.table(f"{CATALOG}.{SCHEMA}.{name}").count()


for t in ("documents", "ground_truth", "extraction_gold", "fictional_manifest"):
    print(t, load_kit_table(t))

# COMMAND ----------

# MAGIC %md
# MAGIC ## The files: fetch or find `docs.tgz`, then extract it

# COMMAND ----------

import tarfile, tempfile, urllib.request

ARCHIVE = f"{VOL}/docs.tgz"
if not os.path.exists(ARCHIVE):
    url = dbutils.widgets.get("docs_url")
    if not url:
        raise RuntimeError(f"Upload docs.tgz to {VOL}/ and run again.")
    try:
        with urllib.request.urlopen(url, timeout=600) as r, open(ARCHIVE, "wb") as f:
            shutil.copyfileobj(r, f, length=16 << 20)
    except Exception as e:
        if os.path.exists(ARCHIVE):
            os.remove(ARCHIVE)  # a partial download in our own Volume
        raise RuntimeError(f"Could not fetch {url} ({e}). Download docs.tgz on a machine that can, upload it to {VOL}/ "
                           "and run again.")
print("archive", ARCHIVE, os.path.getsize(ARCHIVE) // 2**20, "MB")

# COMMAND ----------

# Extract docs/<type>/<doc_id>.<ext> only: no absolute paths, no "..", no links, no macOS "._" files. Unpacked on local
# disk first (many small writes), then copied to the Volume, so a rerun replaces the files.
KINDS = (".pdf", ".docx", ".eml", ".html", ".x12")
skipped, n = [], 0
with tempfile.TemporaryDirectory() as tmp, tarfile.open(ARCHIVE, "r:gz") as tar:
    for m in tar.getmembers():
        parts = m.name.split("/")
        base = parts[-1]
        if m.isdir():
            continue
        if (not m.isfile() or len(parts) != 3 or parts[0] != "docs" or ".." in parts or base.startswith("._")
                or not base.endswith(KINDS)):
            skipped.append(m.name)
            continue
        os.makedirs(f"{tmp}/{parts[1]}", exist_ok=True)
        with tar.extractfile(m) as src, open(f"{tmp}/{parts[1]}/{base}", "wb") as dst:
            shutil.copyfileobj(src, dst)
        n += 1
    for typ in sorted(os.listdir(tmp)):
        os.makedirs(f"{VOL}/docs/{typ}", exist_ok=True)
        for base in os.listdir(f"{tmp}/{typ}"):
            shutil.copyfile(f"{tmp}/{typ}/{base}", f"{VOL}/docs/{typ}/{base}")
print(n, "files extracted to", f"{VOL}/docs/;", len(skipped), "skipped", skipped[:5])

# A "._" file on the Volume (from a folder uploaded from a Mac) is removed: it is not a document.
for root, _, files in os.walk(f"{VOL}/docs"):
    for base in files:
        if base.startswith("._"):
            os.remove(os.path.join(root, base))
            print("removed", os.path.join(root, base))

# COMMAND ----------

# MAGIC %md
# MAGIC ## A few documents
# MAGIC
# MAGIC The manifest's `text` is what each file was rendered from; notebook 02 reads the text back from the files.

# COMMAND ----------

display(spark.sql("""SELECT doc_id, type, format, title, date, file_path FROM IDENTIFIER(:catalog || '.' || :schema || '.documents')
WHERE doc_id IN ('news_item-010', 'invoice-001', 'edi_810-001', 'complaint_email-001') ORDER BY doc_id""", args=A))

# COMMAND ----------

# An invoice PDF: the file, and the text its first page carries
pdf = f"{VOL}/docs/invoice/invoice-001.pdf"
raw = open(pdf, "rb").read()
print(pdf, len(raw), "bytes,", raw[:8].decode(), "| pages:", raw.count(b"/Type /Page") - raw.count(b"/Type /Pages"))
print(spark.sql("SELECT text FROM IDENTIFIER(:catalog || '.' || :schema || '.documents') WHERE doc_id = 'invoice-001'",
                args=A).first()["text"][:1500])

# COMMAND ----------

# An EDI 810 (an invoice as an X12 message): the file itself, one segment per line
print(open(f"{VOL}/docs/edi_810/edi_810-001.x12").read()[:1500].replace("~", "~\n"))

# COMMAND ----------

# The Hamburg strike: news_item-010, a web page
print(open(f"{VOL}/docs/news_item/news_item-010.html").read()[:2000])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check: 3,000 files, by type, against the manifest

# COMMAND ----------

files = (spark.createDataFrame([(os.path.splitext(b)[0], t) for t in sorted(os.listdir(f"{VOL}/docs"))
                                for b in os.listdir(f"{VOL}/docs/{t}")], "doc_id STRING, folder STRING"))
files.createOrReplaceTempView("files_on_volume")
by_type = spark.sql("""
SELECT d.type, count(*) AS in_manifest, count(f.doc_id) AS files, count_if(f.folder <> d.type) AS in_wrong_folder
FROM IDENTIFIER(:catalog || '.' || :schema || '.documents') d LEFT JOIN files_on_volume f ON f.doc_id = d.doc_id
GROUP BY d.type ORDER BY d.type""", args=A).toPandas()
display(by_type)
extra = spark.sql("""SELECT count(*) AS n FROM files_on_volume f
WHERE f.doc_id NOT IN (SELECT doc_id FROM IDENTIFIER(:catalog || '.' || :schema || '.documents'))""", args=A).first()["n"]
assert len(by_type) == 29 and by_type.in_manifest.sum() == 3000, by_type
assert (by_type.files == by_type.in_manifest).all() and by_type.in_wrong_folder.sum() == 0 and extra == 0, (by_type, extra)
assert not [b for _, _, fs in os.walk(f"{VOL}/docs") for b in fs if b.startswith("._")]
print("3,000 files in 29 folders, each in the manifest; the Hamburg strike is",
      f"{VOL}/docs/news_item/news_item-010.html. Next, 02_parse")
