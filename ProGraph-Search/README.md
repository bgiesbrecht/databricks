# ProGraph-Search

Synthetic business documents written over TPC-H, searched and queried as one graph with
[ProGraph](https://gitlab.com/briceg/prograph) on a Databricks SQL warehouse. It is packaged as a Databricks Asset Bundle
that installs with no internet access from the workspace.

- `notebooks/document_patterns_tpch.py` shows three ways to use documents beside TPC-H:
  - fields read from each document and resolved to TPC-H keys, queried as one graph in SPARQL and Cypher;
  - free triples written by a model;
  - a top-k search whose hits fill a graph query.
- `notebooks/in_query_search.py` runs the search inside the SPARQL query: one SQL statement that calls `vector_search`
  and joins the hits to the documents and TPC-H. It does this with nearest-neighbour search and with hybrid search
  (nearest neighbours fused with full-text matches).

Everything here is synthetic. The 3,000 documents (invoices, credit memos, EDI 810/856, complaints, news items, recall
notices and 23 more types) were generated over TPC-H SF100. Their companies, people, brands and trade measures are
invented, every email domain ends in `.example`, and each fact a document states is checked against the TPC-H tables.

## What it needs

- A workspace with Unity Catalog, serverless compute (notebooks and jobs, environment version 4), a serverless SQL
  warehouse, Mosaic AI Vector Search, and the `databricks-gte-large-en` embedding endpoint, or another embedding
  endpoint: set `embedding_endpoint`.
- `CREATE SCHEMA` on the catalog you name.
- TPC-H SF100: `samples.tpch_sf100` (lineitem 600,037,902 rows), or your own copy of the eight standard tables at SF100
  (set `tpch` to its `catalog.schema`). A workspace without the `samples` catalog needs the copy; the documents name
  SF100 keys, so a smaller scale factor gives different answers.
- A current Databricks CLI (bundles with `schemas` and `volumes` resources).

## Install

```bash
databricks bundle deploy -t dev --var warehouse_id=<serverless warehouse id> [--var catalog=<catalog>]
databricks bundle run -t dev prograph_search_setup      # tables, wheels, Vector Search index
databricks bundle run -t dev prograph_search_notebooks  # both notebooks, end to end
```

The `dev` target prefixes the schema with your user name. `prod` uses the names as given, under `/Workspace/Shared`.
Then open the notebooks from the bundle's folder in the workspace and run them with the same widget values.

### Offline install

The setup job's `wheels` task fetches `wheels.zip` from this repository's release `prograph-search-675a293`
(the `wheels_url` variable). Where the workspace cannot reach GitHub:

1. Download `wheels.zip` on a machine that can.
2. Unzip it.
3. Upload its `.whl` files to `/Volumes/<catalog>/<schema>/<volume>/wheels/` (Catalog Explorer, or
   `databricks fs cp -r`).
4. Run the setup job again. The task sees the wheels and skips the download.

The notebooks install only from that folder (`pip install --no-index --find-links`).

`wheels.zip` holds the packages that serverless environment version 4 (Python 3.12) lacks, for both aarch64 and
x86_64 (pip picks the right ones):

- ProGraph `1.4.4+g675a293`, built from ProGraph's main at commit 675a29334. This is unreleased: the local version label
  says which commit it is.
- pyarrow 26 (ProGraph needs 20 or later; the environment has 19), rdflib, structlog and antlr4-python3-runtime.
- databricks-sql-connector and databricks-vectorsearch, with their dependencies.

## Variables

| variable | default | what it is |
|---|---|---|
| `catalog` | `main` | catalog the kit's schema is made in |
| `schema` | `prograph_search` | schema for the tables, the Volume and the index |
| `volume` | `kit` | Volume for the wheels and the staged data |
| `tpch` | `samples.tpch_sf100` | TPC-H SF100 schema |
| `warehouse_id` | (required) | serverless SQL warehouse for the graph queries |
| `vs_endpoint` | `prograph_search_vs` | Vector Search endpoint (made if missing) |
| `vs_index` | empty: `<catalog>.<schema>.doc_chunks_idx` | index over the chunks |
| `embedding_endpoint` | `databricks-gte-large-en` | embedding model of the index |
| `extraction` | `precomputed` | `precomputed` loads the fields read from the documents; `ai_functions` reads them again with `ai_extract` from the shipped parsed text |
| `wheels_url` | the release's `wheels.zip` | where setup fetches the wheels; empty when you upload them yourself |

## What setup does

1. **load_kit.** Loads `data/` (33 tables, about 4 MB of Parquet: the documents, their parsed text, chunks,
   extracted fields and triples, ground truth and word lists) into `<catalog>.<schema>`. It builds the company-name
   views over TPC-H and the two tables derived from them (`customer_ka`, `supplier_n`). With
   `extraction = ai_functions`, it reruns `src/kit/sql/12_a1_extract.sql` and `13_a1_doc_fields.sql`.
2. **wheels.** Puts the wheels on the Volume.
3. **vector_index.** Builds a Delta Sync index with managed embeddings over `chunks.text`, and waits until it holds
   all 3,018 chunks.

Nothing is written outside `<catalog>.<schema>`, except the Vector Search endpoint, if you let setup make it. To
remove everything, run `databricks bundle destroy -t dev`, then delete the endpoint if setup made it.

The raw documents (PDF, DOCX, EML and EDI files, 133 MB) are attached to the release as `docs.tgz`. They are only
needed to rerun parsing from scratch with `ai_parse_document`: `src/kit/sql/06_parse.sql` to `11_chunks.sql`, with
`{kit}`, `{tpch}` and `{volume}` filled in.

## Results (measured 2026-12-01, serverless SQL warehouse, DBSQL 2026.46)

- **Fields as graph data.** The main notebook's section 2 answers its questions from the fields resolved to TPC-H
  keys, in SPARQL and Cypher, and shows how each reference was resolved.
- **Top-5 search, then the graph** (10 questions, expected answers in `src/kit/step4/step4_expected.json`). 5 of 10 are fully right. A question about one event (a strike, a
  fire, a recall) or one company is right. A question that needs many documents (all late-delivery complaints) gets
  only the 5 the search returns. That is a limit of top-k search, not of the graph.
- **Search inside the query.** The strike question ("dock strike in Hamburg", top 5) compiles to one statement,
  17 rows, equal to the two-step form.
- **Hybrid against nearest neighbours**, same index, top 5:
  - The 10 questions: the same verdicts (5 of 10 fully right).
  - 16 lookups by a printed name or code:
    - customer names: 11 of 17 relevant documents in the top 5, against 8;
    - supplier names: 8 of 20, against 7;
    - order and document numbers: 2 of 17, against 0.
  - The strike question: 14 rows against 17, 9 in common. Each brings in other ports' strikes; the graph's port field
    narrows both to Hamburg.
- **Search gives recall; the graph gives precision.** Exact codes and places are better matched on the extracted
  fields than by search.

## Limits

- Search inside the query needs a serverless (or pro) SQL warehouse with `vector_search`; Lakehouse RT refuses it by
  name.
- Vector Search returns at most 100 candidates per search; the graph filters after the search, so an answer can be
  shorter than its LIMIT.
- The hybrid score is a fused rank score, comparable only within one search.
- The fields are only as good as their extraction. Free-text fields such as an event type vary ("strike", "dock
  worker strike"), so match them loosely.
