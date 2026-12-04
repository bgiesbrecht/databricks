# ProGraph-Search

Synthetic business documents written over TPC-H, read with Databricks AI functions, searched with Vector Search, and
queried together with TPC-H as one graph with [ProGraph](https://gitlab.com/briceg/prograph) on a Databricks SQL
warehouse. Ten numbered notebooks take you from the raw documents to graph answers, search and security.

## Run it: the notebooks, in order

1. **Upload** this folder (`ProGraph-Search`, with `notebooks/`, `data/` and `src/` side by side) to your workspace:
   Workspace, Import, or a Git folder of this repository. The notebooks read `../data` and `../src` beside them.
2. **Open `notebooks/00_setup`**, attach serverless compute (environment version 4), fill the widgets (`catalog`,
   `schema`, `warehouse_id`, `vs_endpoint`) and run it. Use the same widget values in every notebook.
3. **Run 01 to 05 in order**, then 07 and 08. 06 and 09 are optional.

| notebook | what it does | writes | cost |
|---|---|---|---|
| `00_setup` | checks the prerequisites; makes the schema and Volume; puts the wheels on the Volume | schema, Volume, `wheels/` | none |
| `01_documents` | puts the 3,000 document files on the Volume (`docs.tgz`) and loads their manifest | `docs/<type>/`, `documents`, `ground_truth` | none |
| `02_parse` | each document's text: `ai_parse_document` for PDFs and Word files | `parsed`, `parsed_text` | run: model, 3 min at `sample = 10`; load: none |
| `03_chunks_and_index` | chunks of about 300 words, and a Delta Sync Vector Search index over them | `chunks`, `doc_chunks_idx` | embeddings, a few minutes |
| `04_extract_fields` | each document type's fields, read by `ai_extract` | `extracted`, `extracted_a1` | run: model, 33 min at `sample = 10`, hours for all; load: none |
| `05_resolve_to_keys` | the fields normalised and each reference resolved to a TPC-H key | `doc_fields`, `doc_lines`, `customer_ka`, `supplier_n` | none |
| `06_measure` (optional) | the trial's figures: fields 96% right, references 94% resolved; free triples if asked | nothing (or `triples_*`) | none (model if `triples = run`) |
| `07_graph` | the documents and TPC-H as one graph, in SPARQL and Cypher, from the Hamburg strike | nothing | warehouse |
| `08_search_then_graph` | search finds, the graph completes: vector, in-query, hybrid, and BM25 on Lakebase if set up | nothing | warehouse |
| `09_security` (optional) | row filters and column masks on copies of the tables, split search, and a probe of what you see | `secure_*`, policies, two indexes | about 8 min; 22 GB of copies |

**The `mode` and `sample` widgets** (notebooks 02 and 04, the two that call a model):

- `mode = load` (the default) makes no model call: it loads the text and fields the kit measured, from `data/`.
  `mode = run` calls `ai_parse_document` and `ai_extract` on the documents.
- `sample = all` takes every document. `sample = N` takes the first N of each of the 29 types, plus the two Hamburg
  strike articles: `sample = 10` is about 290 documents, a cheap trial of `mode = run`. The notebooks after 02 follow
  whatever `parsed_text` holds.

With `mode = load` the whole sequence makes no model call but the embeddings of the index, and 05 rebuilds the kit's
`doc_fields` and `doc_lines` exactly. Each notebook says what it reads, writes and costs, and ends with a check cell.
Each can be rerun: it replaces its own tables (`CREATE OR REPLACE`) in its schema and nothing outside it, except the
Vector Search endpoint, which 03 creates if it does not exist.

## What it needs

- A workspace with Unity Catalog, serverless compute (notebooks and jobs, environment version 4), a serverless SQL
  warehouse, Mosaic AI Vector Search, and the `databricks-gte-large-en` embedding endpoint (or another: set
  `embedding_endpoint`).
- `CREATE SCHEMA` on the catalog you name.
- TPC-H SF100: `samples.tpch_sf100` (lineitem 600,037,902 rows), or your own copy of the eight standard tables at SF100
  (set `tpch` to its `catalog.schema`). The documents name SF100 keys, so a smaller scale factor gives other answers.
- For `mode = run`: the AI functions (`ai_parse_document`, `ai_extract`) in the workspace's region.

### Without internet access from the workspace

00 fetches `wheels.zip`, and 01 `docs.tgz`, from this repository's release `prograph-search-675a293`. Where the
workspace cannot reach GitHub, download both on a machine that can, then:

- unzip `wheels.zip` and upload its `.whl` files to `/Volumes/<catalog>/<schema>/<volume>/wheels/`;
- upload `docs.tgz` as it is to `/Volumes/<catalog>/<schema>/<volume>/docs.tgz` (do not unpack it on a Mac: that adds
  `._*` files);
- run 00 and 01 again. They see the files and skip the download. The notebooks install the wheels only from the
  Volume (`pip install --no-index --find-links`).

`wheels.zip` holds the packages that serverless environment version 4 (Python 3.12) lacks, for both aarch64 and
x86_64: ProGraph `1.4.4+g675a293` (built from ProGraph's main at commit 675a29334, unreleased; the local version label
says which commit), pyarrow 26, rdflib, structlog, antlr4-python3-runtime, databricks-sql-connector and
databricks-vectorsearch.

## Or deploy with the bundle

The folder is also a Databricks Asset Bundle, with two jobs: the setup job runs 00 to 05 in order with `mode = load`
(no model calls), and the notebooks job runs 07 and 08.

```bash
databricks bundle deploy -t dev --var warehouse_id=<serverless warehouse id> [--var catalog=<catalog>]
databricks bundle run -t dev prograph_search_setup        # notebooks 00 to 05, mode = load
databricks bundle run -t dev prograph_search_notebooks    # notebooks 07 and 08
databricks bundle run -t dev prograph_search_setup --params mode=run,sample=10   # a trial with model calls
```

The job parameters reach every notebook as its widgets. The `dev` target prefixes the schema with your user name.
`prod` uses the names as given, under `/Workspace/Shared/.bundle/prograph-search/<schema>`: one folder per schema, so
two deployments in one workspace keep their own files. Run 06 and 09 by hand from the bundle's folder.

| variable | default | what it is |
|---|---|---|
| `catalog` | `main` | catalog the kit's schema is made in |
| `schema` | `prograph_search` | schema for the tables, the Volume and the index |
| `volume` | `kit` | Volume for the wheels, the documents and the staged data |
| `tpch` | `samples.tpch_sf100` | TPC-H SF100 schema |
| `warehouse_id` | (required) | serverless SQL warehouse for the graph queries |
| `vs_endpoint` | `prograph_search_vs` | Vector Search endpoint (made by 03 if missing) |
| `vs_index` | empty: `<catalog>.<schema>.doc_chunks_idx` | index over the chunks |
| `embedding_endpoint` | `databricks-gte-large-en` | embedding model of the index |
| `wheels_url` | the release's `wheels.zip` | where 00 fetches the wheels; empty when you upload them |
| `docs_url` | the release's `docs.tgz` | where 01 fetches the documents; empty when you upload them |

## The documents

Everything here is synthetic. The 3,000 documents (invoices, credit memos, EDI 810/856, complaints, news items, recall
notices and 23 more types; PDF, scanned PDF, Word, e-mail, web pages and EDI X12) were generated over TPC-H SF100.
Their companies, people, brands and trade measures are invented, every email domain ends in `.example`, and each fact
a document states is checked against the TPC-H tables (06, section 2: 29,067 facts, 0 mismatched).

## Results (measured 2026-12-01, serverless SQL warehouse, DBSQL 2026.46)

- **Fields as graph data** (06, 07). `ai_extract` reads the fields with precision 0.966 and recall 0.959; 94.4% of the
  5,155 references the documents print resolve to a TPC-H key, and 4,833 of 4,835 resolved keys are right. 07 answers
  its questions from them, in SPARQL and Cypher, with the same rows.
- **Top-5 search, then the graph** (08, section 6; 10 questions, expected answers in
  `src/kit/step4/step4_expected.json`). 5 of 10 are fully right. A question about one event (a strike, a fire, a
  recall) or one company is right. A question that needs many documents (all late-delivery complaints) gets only the 5
  the search returns: a limit of top-k search, not of the graph.
- **Search inside the query** (08, section 2). The strike question ("dock strike in Hamburg", top 5) compiles to one
  statement, 17 rows, equal to the two-step form.
- **Hybrid against nearest neighbours** (08, section 4), same index, top 5:
  - the 10 questions: the same verdicts;
  - 16 lookups by a printed name or code: customer names 11 of 17 relevant documents in the top 5, against 8; supplier
    names 8 of 20, against 7; order and document numbers 2 of 17, against 0;
  - the strike question: 14 rows against 17, 9 in common. Each brings in other ports' strikes; the graph's port field
    narrows both to Hamburg.
- **Search gives recall; the graph gives precision.** Exact codes and places are better matched on the extracted
  fields than by search.
- **Security** (09). Each person gets the graph answer their groups allow: the same SPARQL query gives each program's
  readers their own customers, orders and revenue; a document's links never point into another program; PII is
  masked outside the PII group; the restricted documents' search is refused to anyone without its grant.

## Limits

- Search inside the query needs a serverless (or pro) SQL warehouse with `vector_search`; Lakehouse RT refuses it by
  name.
- Vector Search returns at most 100 candidates per search; the graph filters after the search, so an answer can be
  shorter than its LIMIT.
- The hybrid score is a fused rank score, comparable only within one search.
- The fields are only as good as their extraction. Free-text fields such as an event type vary ("strike", "dock
  worker strike"), so match them loosely.
- A `mode = run` pass gives figures close to the measured ones, not equal: the model's answers vary a little.
