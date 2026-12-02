# Databricks notebook source
# MAGIC %md
# MAGIC # Setup 2: the wheels, on the Volume
# MAGIC
# MAGIC The notebooks install ProGraph and its dependencies from `/Volumes/<catalog>/<schema>/<volume>/wheels` with no
# MAGIC package index. This task fetches `wheels.zip` from the release URL once; where the workspace cannot reach it,
# MAGIC upload the zip's contents to that folder by hand (README, "Offline install") and run the job again.

# COMMAND ----------

import glob, io, os, urllib.request, zipfile

for w, d in (("catalog", "main"), ("schema", "prograph_search"), ("volume", "kit"), ("wheels_url", "")):
    dbutils.widgets.text(w, d)
WHEELS = f"/Volumes/{dbutils.widgets.get('catalog')}/{dbutils.widgets.get('schema')}/{dbutils.widgets.get('volume')}/wheels"
os.makedirs(WHEELS, exist_ok=True)
if glob.glob(f"{WHEELS}/prograph-*.whl"):
    print("wheels already on the Volume:", len(glob.glob(f"{WHEELS}/*.whl")))
else:
    url = dbutils.widgets.get("wheels_url")
    try:
        data = urllib.request.urlopen(url, timeout=120).read()
    except Exception as e:
        raise RuntimeError(f"could not fetch {url} ({e}). Upload wheels.zip's files to {WHEELS} and run the job again.")
    zipfile.ZipFile(io.BytesIO(data)).extractall(WHEELS)
    print("wheels fetched:", len(glob.glob(f"{WHEELS}/*.whl")))
