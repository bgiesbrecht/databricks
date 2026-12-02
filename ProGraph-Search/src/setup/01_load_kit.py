# Databricks notebook source
# MAGIC %md
# MAGIC # Setup 1: the kit's tables
# MAGIC
# MAGIC Loads the kit's tables from the bundle's `data/` folder into `<catalog>.<schema>` (through the Volume, so the
# MAGIC Parquet types are kept), turns on the change data feed of `chunks` for the Vector Search index, and builds
# MAGIC the tables derived from TPC-H (the documents' company names over `customer` and `supplier`). With
# MAGIC `extraction = ai_functions` it also reads the fields again with `ai_extract` from the shipped parsed text,
# MAGIC in place of the precomputed `doc_fields` and `doc_lines`. Nothing outside `<catalog>.<schema>` is written.

# COMMAND ----------

import glob, os, re, shutil

for w, d in (("catalog", "main"), ("schema", "prograph_search"), ("volume", "kit"), ("tpch", "samples.tpch_sf100"),
             ("extraction", "precomputed")):
    dbutils.widgets.text(w, d)
CATALOG, SCHEMA, VOLUME = (dbutils.widgets.get(w) for w in ("catalog", "schema", "volume"))
KIT, TPCH, EXTRACTION = f"{CATALOG}.{SCHEMA}", dbutils.widgets.get("tpch"), dbutils.widgets.get("extraction")
assert EXTRACTION in ("precomputed", "ai_functions"), f"extraction is precomputed or ai_functions, not {EXTRACTION!r}"
DATA, SQL = os.path.abspath("../../data"), os.path.abspath("../kit/sql")
STAGE = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/data"

# COMMAND ----------

os.makedirs(STAGE, exist_ok=True)
tables = sorted(os.path.basename(p)[: -len(".parquet")] for p in glob.glob(f"{DATA}/*.parquet"))
for t in tables:
    shutil.copy(f"{DATA}/{t}.parquet", f"{STAGE}/{t}.parquet")
    spark.read.parquet(f"{STAGE}/{t}.parquet").write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{KIT}.{t}")
spark.sql(f"ALTER TABLE {KIT}.chunks SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")
print(len(tables), "tables loaded into", KIT)

# COMMAND ----------

def run_file(name, only=None):
    """The kit's SQL file `name`, its placeholders filled; with `only`, just the statements creating those tables."""
    text = "\n".join(l for l in open(f"{SQL}/{name}").read().splitlines() if not l.strip().startswith("--"))
    text = text.replace("{kit}", KIT).replace("{tpch}", TPCH)
    for s in (s.strip() for s in re.split(r";\s*\n", text + "\n")):
        if not s:
            continue
        if only and not any(re.match(rf"CREATE OR REPLACE (TABLE|VIEW) {re.escape(KIT)}\.{t}\b", s) for t in only):
            continue
        spark.sql(s)

run_file("02_name_views.sql")
if EXTRACTION == "ai_functions":
    run_file("12_a1_extract.sql")
    run_file("13_a1_doc_fields.sql")
else:
    run_file("13_a1_doc_fields.sql", only=("customer_ka", "supplier_n"))
for t in ("documents", "chunks", "doc_fields", "doc_lines", "customer_ka", "supplier_n"):
    print(t, spark.table(f"{KIT}.{t}").count())
