# Databricks notebook source
# MAGIC %md
# MAGIC # 00 Setup: prerequisites, the schema, the Volume and the wheels
# MAGIC
# MAGIC **What it does.** Checks what the kit needs: Unity Catalog, serverless compute, the SQL warehouse, the Vector
# MAGIC Search endpoint, the embedding endpoint, and TPC-H SF100 with its row counts. Then it creates the schema and the
# MAGIC Volume (if they do not exist), puts the wheels on the Volume and installs them once to prove they work.
# MAGIC
# MAGIC **Reads.** The TPC-H schema the `tpch` widget names, and `wheels.zip` from the `wheels_url` widget (or the
# MAGIC wheels you uploaded to the Volume).
# MAGIC
# MAGIC **Writes.** The schema `<catalog>.<schema>`, the Volume `<volume>` in it, and
# MAGIC `/Volumes/<catalog>/<schema>/<volume>/wheels/`. Nothing outside the schema.
# MAGIC
# MAGIC **Costs.** No model calls. A minute or two.
# MAGIC
# MAGIC Run it on serverless compute, environment version 4. Every notebook takes the same widgets: fill them once here
# MAGIC and use the same values in 01 to 09.

# COMMAND ----------

dbutils.widgets.text("catalog", "main", "catalog")
dbutils.widgets.text("schema", "prograph_search", "schema")
dbutils.widgets.text("volume", "kit", "volume")
dbutils.widgets.text("tpch", "samples.tpch_sf100", "TPC-H SF100 schema")
dbutils.widgets.text("warehouse_id", "", "serverless SQL warehouse id")
dbutils.widgets.text("vs_endpoint", "prograph_search_vs", "Vector Search endpoint")
dbutils.widgets.text("embedding_endpoint", "databricks-gte-large-en", "embedding endpoint")
dbutils.widgets.text("wheels_url", "https://github.com/bgiesbrecht/databricks/releases/download/prograph-search-675a293/wheels.zip",
                     "wheels.zip URL (empty: uploaded)")

CATALOG, SCHEMA, VOLUME = (dbutils.widgets.get(w) for w in ("catalog", "schema", "volume"))
TPCH, WAREHOUSE = dbutils.widgets.get("tpch"), dbutils.widgets.get("warehouse_id")
A = {"catalog": CATALOG, "schema": SCHEMA, "volume": VOLUME, "tpch": TPCH}
WHEELS = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/wheels"

# COMMAND ----------

# MAGIC %md
# MAGIC ## The prerequisites

# COMMAND ----------

import os
from databricks.sdk import WorkspaceClient

w = WorkspaceClient()
checks = []

def check(name, ok, detail=""):
    checks.append((name, bool(ok), str(detail)))
    print(("ok    " if ok else "FAIL  ") + name + (f": {detail}" if detail else ""))

metastore = spark.sql("SELECT current_metastore() AS m").first()["m"]
check("Unity Catalog", metastore, metastore)
runtime = os.environ.get("DATABRICKS_RUNTIME_VERSION", "")
check("serverless compute", runtime.startswith("client."), f"environment {runtime}, Spark {spark.version}")

try:
    wh = w.warehouses.get(WAREHOUSE)
    check("SQL warehouse", wh.enable_serverless_compute, f"{wh.name}, serverless: {wh.enable_serverless_compute}, state {wh.state.value}")
except Exception as e:
    check("SQL warehouse", False, f"set the warehouse_id widget to a serverless SQL warehouse id ({type(e).__name__})")

endpoint = dbutils.widgets.get("vs_endpoint")
try:
    ep = w.vector_search_endpoints.get_endpoint(endpoint)
    check("Vector Search endpoint", True, f"{endpoint}: {ep.endpoint_status.state.value}")
except Exception:
    check("Vector Search endpoint", True, f"{endpoint} does not exist yet: notebook 03 creates it")

try:
    emb = w.serving_endpoints.get(dbutils.widgets.get("embedding_endpoint"))
    check("embedding endpoint", emb.state.ready.value == "READY", f"{emb.name}: {emb.state.ready.value}")
except Exception as e:
    check("embedding endpoint", False, f"{dbutils.widgets.get('embedding_endpoint')} not found ({type(e).__name__})")

# COMMAND ----------

# TPC-H SF100: the eight tables and their published row counts. The documents name SF100 keys, so a smaller scale
# factor gives other answers. (Notebook 06 also checks a hash of every row.)
counts = spark.sql("""
SELECT 'region' AS table_name, count(*) AS row_count, 5 AS expected FROM IDENTIFIER(:tpch || '.region')
UNION ALL SELECT 'nation', count(*), 25 FROM IDENTIFIER(:tpch || '.nation')
UNION ALL SELECT 'supplier', count(*), 1000000 FROM IDENTIFIER(:tpch || '.supplier')
UNION ALL SELECT 'customer', count(*), 15000000 FROM IDENTIFIER(:tpch || '.customer')
UNION ALL SELECT 'part', count(*), 20000000 FROM IDENTIFIER(:tpch || '.part')
UNION ALL SELECT 'partsupp', count(*), 80000000 FROM IDENTIFIER(:tpch || '.partsupp')
UNION ALL SELECT 'orders', count(*), 150000000 FROM IDENTIFIER(:tpch || '.orders')
UNION ALL SELECT 'lineitem', count(*), 600037902 FROM IDENTIFIER(:tpch || '.lineitem')""", args=A).toPandas()
display(counts)
check("TPC-H SF100 row counts", (counts.row_count == counts.expected).all(), TPCH)

failed = [name for name, ok, _ in checks if not ok]
assert not failed, f"fix these first: {failed}"

# COMMAND ----------

# MAGIC %md
# MAGIC ## The schema and the Volume

# COMMAND ----------

spark.sql("CREATE SCHEMA IF NOT EXISTS IDENTIFIER(:catalog || '.' || :schema) "
          "COMMENT 'ProGraph-Search: synthetic documents over TPC-H, their fields, chunks and index'", args=A)
spark.sql("CREATE VOLUME IF NOT EXISTS IDENTIFIER(:catalog || '.' || :schema || '.' || :volume)", args=A)
print("schema", f"{CATALOG}.{SCHEMA}", "and Volume", f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## The wheels, on the Volume
# MAGIC
# MAGIC The notebooks that query the graph (07, 08, 09) install ProGraph and its dependencies from
# MAGIC `/Volumes/<catalog>/<schema>/<volume>/wheels/` with no package index, so the workspace needs no internet there.
# MAGIC This cell fetches `wheels.zip` from `wheels_url` once. Where the workspace cannot reach it:
# MAGIC
# MAGIC 1. download `wheels.zip` from the release on a machine that can;
# MAGIC 2. unzip it;
# MAGIC 3. upload its `.whl` files to `/Volumes/<catalog>/<schema>/<volume>/wheels/` (Catalog Explorer, Upload to volume);
# MAGIC 4. run this notebook again: it sees the wheels and skips the download.
# MAGIC
# MAGIC The zip holds ProGraph `1.4.4+g675a293` (built from ProGraph's main at commit 675a29334, unreleased),
# MAGIC pyarrow 26, rdflib, structlog, antlr4-python3-runtime, databricks-sql-connector and databricks-vectorsearch, for
# MAGIC both aarch64 and x86_64.

# COMMAND ----------

import glob, io, os, urllib.request, zipfile

os.makedirs(WHEELS, exist_ok=True)
if glob.glob(f"{WHEELS}/prograph-*.whl"):
    print("wheels already on the Volume:", len(glob.glob(f"{WHEELS}/*.whl")))
else:
    url = dbutils.widgets.get("wheels_url")
    if not url:
        raise RuntimeError(f"No wheels in {WHEELS}. Upload wheels.zip's .whl files there (see above) and run again.")
    try:
        data = urllib.request.urlopen(url, timeout=300).read()
    except Exception as e:
        raise RuntimeError(f"Could not fetch {url} ({e}). Upload wheels.zip's .whl files to {WHEELS} and run again.")
    with zipfile.ZipFile(io.BytesIO(data)) as z:
        for name in z.namelist():
            base = os.path.basename(name)
            if base.endswith(".whl") and not base.startswith("._"):
                with open(f"{WHEELS}/{base}", "wb") as f:
                    f.write(z.read(name))
    print("wheels fetched:", len(glob.glob(f"{WHEELS}/*.whl")))

# COMMAND ----------

# Install from the Volume, with no package index, to prove the wheels work here.
import subprocess, sys
subprocess.check_call([sys.executable, "-m", "pip", "install", "-q", "--no-index", "--find-links", WHEELS,
                       "prograph", "databricks-sql-connector", "databricks-vectorsearch"])
dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check

# COMMAND ----------

import importlib.metadata as md

catalog, schema, volume = (dbutils.widgets.get(w) for w in ("catalog", "schema", "volume"))
versions = {p: md.version(p) for p in ("prograph", "pyarrow", "databricks-sql-connector", "databricks-vectorsearch")}
print(versions)
import prograph  # noqa: E402,F401
assert versions["prograph"].startswith("1.4.4"), versions
assert spark.catalog.databaseExists(f"{catalog}.{schema}")
assert spark.sql("""SELECT 1 FROM IDENTIFIER(:c || '.information_schema.volumes')
WHERE volume_schema = :s AND volume_name = :v""", args={"c": catalog, "s": schema, "v": volume}).count() == 1
print("setup done: next, 01_documents")
