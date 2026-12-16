# secure_docs: secure document search with the FILE type

Ten notebooks and this README, nothing else: no wheels, no parquet, no package downloads. Search runs as SQL on Lakehouse RT or
a SQL warehouse (no index), or optionally on Vector Search. Settings live in `_config`, and each step
pulls them in with `%run ./_config`. Bring your own documents and a `labels.csv`.

| Notebook | Does |
|---|---|
| `_config` | settings (catalog, schema, levels, clearance, fields, search) and shared helpers |
| `00_labels_from_folder` | optional: for documents already in a volume (such as the earlier kit's 3,000), copies them into landing and writes a `labels.csv` from their folders, by `RULE` |
| `01_load_and_parse` | creates the schema and volumes; copies each new labelled file into its level's volume; `doc_files` (a `FILE EXTERNAL` reference with level and categories); parses the text into `parsed_text` |
| `02_chunks_and_index` | labelled chunks (never less restricted than the document) and their embeddings; with `SEARCH_BACKEND = "vector_search"`, one Vector Search index per level |
| `03_extract_fields` | `ai_extract` of the fields per document type (`FIELDS` in `_config`) into `doc_fields` |
| `03b_resolve_facts` | resolves the extracted event facts to TPC-H keys and dates in `doc_facts` (event type, nation key, start and end), in the shape the ProGraph A1 mapping reads |
| `04_security` | `level_rank`, `clearance`, `can_read`, `custom_access` (your rules), row filters, grants (printed unless `APPLY_GRANTS`), an audit and a search check |
| `_wordlists` | the earlier kit's company-name word lists, built from code (seeded, Faker 40.63.0); 06 loads it |
| `06_search_and_graph` | installs ProGraph from wheels on a volume, searches (on Lakehouse RT), shows the hits' resolved facts and asks ProGraph which key-account orders each strike found puts at risk |
| `05_reclassify` | applies changed labels in either direction: copy the file, check its checksum, update the reference, then delete the old copy; relabels the chunks (and, with vector_search, moves them between indexes); `reclass_log` |

## Requirements

- Unity Catalog, and a workspace admin who has turned on the **File type** preview (Settings, Previews). It can take
  a few minutes to take effect.
- Serverless notebooks with **Environment version 6 or later**, or Databricks Runtime 18 LTS or later. Set the
  version in each notebook's Environment panel, or in the job.
- `ai_parse_document`, `ai_extract` and `ai_query`, plus the pay-per-token embedding endpoint
  (`databricks-gte-large-en` by default).
- For search, one of:
  - **Lakehouse RT** (recommended) or any SQL warehouse, with `SEARCH_BACKEND = "sql"` and its id in
    `SEARCH_WAREHOUSE_ID`. Leave the id empty to search on the notebook's compute, which works but is slower.
  - **Vector Search**, with `SEARCH_BACKEND = "vector_search"`. `02` creates the endpoint if missing.
- Privileges for whoever runs the pipeline: create schemas, volumes, tables and functions in the catalog. To
  search, readers need CAN QUERY on the embedding endpoint and, for the sql backend, CAN USE on the search warehouse.

## Run it

1. Edit `_config`: at least `CATALOG`, `SCHEMA`, `LEVELS`, `CLEARANCE`, `READERS_GROUP` and `FIELDS`.
2. Get the documents and `labels.csv` into the landing volume, in one of two ways:
   - **Documents already in a volume** (such as the earlier kit's `/Volumes/<catalog>/prograph_search/kit/docs/`):
     set `SOURCE_DIR` and `RULE` in `00_labels_from_folder` and run it. `RULE = "prograph_demo"` gives the earlier
     kit's 150 CUI documents (the 8 hand-picked as `cui_specified` + `PRVCY`, the 142 hash-picked as `cui_basic`).
     Check the `labels.csv` it writes.
   - **New documents:** run `01_load_and_parse` once (it creates the volumes, then stops), upload the documents to
     `/Volumes/<catalog>/<schema>/landing/files/` (any folder layout) and `labels.csv` to
     `/Volumes/<catalog>/<schema>/landing/labels.csv`.
3. `FIELDS` in `_config` holds the earlier kit's fields for its 29 document types, plus a default (`*`) for others.
4. Run `01` → `02` → `03` → `03b` → `04`. Check the grants `04` prints, then set `APPLY_GRANTS = True` and rerun `04`, or run
   them yourself.
5. When labels change, edit `labels.csv` and run `05_reclassify`.

`labels.csv`:

```
path,level,categories,type,doc_id
invoices/inv-001.pdf,public,,invoice,inv-001
news/item-007.html,cui_basic,PROPIN,news_item,item-007
hr/memo-3.docx,cui_specified,PRVCY;PROPIN,memo,
```

`path` is relative to `landing/files/`. `categories` are separated by `;`. `type` chooses the fields in 03 and
defaults to `document`. `doc_id` defaults to the file name without its extension. Every value of `level` must be in
`LEVELS`.

## How access works

| Layer | Protects | Mechanism |
|---|---|---|
| A volume per level | the **files** | READ VOLUME for the principals cleared for that level (and higher) |
| Row filters | `doc_files`, `parsed_text`, `chunks`, `doc_fields` | `doc_access` = `can_read(level, categories)` and `custom_access(doc_id, level, categories)` |
| Search | the same rows as `chunks` | **sql** (default): one statement over `chunks`, so the row filter applies, with no index. **vector_search**: SELECT on `chunks_<level>_idx` decides which levels can be searched. The indexes hold only an opaque id and the vector, so a hit's text still comes only through `chunks` |

## Search

`secure_search(question)` in `_config` embeds the question with the pay-per-token model endpoint. Lakehouse RT can't
call `ai_query`, so the vector is computed first and written into the SQL as a FLOAT array. Then:

- **sql:** `search_sql` builds one statement:
  - an exact ranking by `vector_cosine_similarity(embedding, <question>)` over every chunk the reader may see;
  - a keyword ranking (`search_substring` on the question's words, by number of words matched);
  - the best `SEARCH_CANDIDATES` of each, fused by reciprocal rank.

  It is plain SQL, so an app can send the same statement, as the reader, to the warehouse. It reads only `chunks`.
  **Lakehouse RT cannot read tables with a FILE column** (`doc_files` fails with `Table contains FILE columns but
  does not have the required 'fileType' ... feature`), so query `doc_files` and open files on a SQL warehouse. `search_substring` works
  on Lakehouse RT and on SQL warehouses; `search_word` (whole words only) is not available on Lakehouse RT.
- **vector_search:** queries each level's index the reader may query, then reads those ids' text from `chunks`.

Measured on a Large Lakehouse RT warehouse, as exact search over synthetic 1,024-dimension chunks (median of 4 runs,
server execution time):

| Chunks | Execution | At the client, through the API |
|---:|---:|---:|
| 41 | 21–23 ms | 0.33 s |
| 100,000 | about 170 ms | 0.47 s |
| 1,000,000 (3.8 GB of vectors) | 185–210 ms | 0.48–0.64 s |

Embedding the question adds 0.2–0.6 s. With a reader cleared for less, the row filter returned only their rows at
the same speed (measured on 41 and 100,000 chunks).

**What we tested.** We ran these as a service principal cleared for `cui_basic` without the PROPIN category, in a
test workspace:
- **Rows:** in all four tables, it saw only public rows and the `cui_basic` rows without PROPIN.
- **Files:** it was denied files in the `cui_specified` volume, and the index feed tables.
- **Search (vector_search):** it was denied the `cui_specified` index. The other indexes returned ids only; asking
  for text failed (`Requested columns to fetch are not present in index`). Of its 9 `cui_basic` hits, only the 4
  without PROPIN came back through `chunks`. The sql backend reads `chunks` itself, so it sees exactly those rows.
- **Reclassification:** after `05`, it saw a document moved down from `cui_specified` to public, as a row and as a
  file, and it lost documents moved up to PROPIN.

**Limits, by design:**
- **Files are protected per volume, not per category or custom rule.** Someone with READ VOLUME on a level's volume
  can read any file in it by its path, even one whose row they can't see. A SQL function can't serve a file to someone
  without READ VOLUME (we tested this: a function's file reads use the caller's rights). If raw downloads need finer
  rules, give those files their own level and volume, or serve them through an app that uses its own identity.
- **`custom_access`** may read any table, because row filters run with the owner's rights. Don't write it as a
  correlated subquery that joins tables (for example `... JOIN x ON x.col = p_level`): `UPDATE` and `MERGE` on the
  filtered tables then fail with `INTERNAL_ERROR: Unsupported correlated subquery`, and `05` stops working. A
  correlated `EXISTS` over one table and `p_doc_id IN (SELECT ...)` both work.
- **Clearance adds up:** a caller gets the highest level and all the categories of every `clearance` row for them
  or their groups.
- `READERS_GROUP` gets a `clearance` row for the lowest level, so it reads public documents.
- The pipeline principal gets a `clearance` row for everything (`*`), because it must see every row to merge and
  update it.

## From documents to the graph (ProGraph)

`03b_resolve_facts` turns what a document says into keys a graph query can join on. For example, `news_item-001`:

| fact | extracted (03) | resolved (03b) |
|---|---|---|
| `event_type` | `strike` (or "strike by dock workers…") | `strike`, the first of `EVENT_TYPES` it contains |
| `event_nation_key` | `Germany` | `7`: `upper(trim())`, `COUNTRY_ALIASES`, then `n_name` in `NATION_TABLE` |
| `event_start` / `event_end` | `12.06.1995` / `23.06.1995` | `1995-06-12` / `1995-06-23`, by `parse_date` |

`06_search_and_graph` does all of this in one notebook: ProGraph from wheels on a volume, the search, the facts and
the SPARQL. Before running it:

1. Download `wheels.zip` from the release
   https://github.com/bgiesbrecht/databricks/releases/tag/prograph-search-675a293 and unzip it (16 `.whl` files,
   ProGraph 1.4.4 and its dependencies, built for Python 3.12 on Linux).
2. Also download `faker-40.63.0-py3-none-any.whl` (https://pypi.org/project/Faker/40.63.0/#files; pure Python, no
   dependencies on Linux). 06 builds the company names with it.
3. `CREATE VOLUME IF NOT EXISTS <catalog>.<schema>.wheels;` and upload the 17 `.whl` files to it (Catalog Explorer,
   Upload to this volume). Or set `PROGRAPH_WHEELS` to wherever they are.
4. In `_config`, set `TPCH_SCHEMA` and `GRAPH_WAREHOUSE_ID` to a **serverless or Pro SQL warehouse**. ProGraph connects through the
   SQL connector, which speaks Thrift, and Lakehouse RT does not accept Thrift. Search still runs on
   `SEARCH_WAREHOUSE_ID` (Lakehouse RT).

**Key accounts without the earlier kit.** The strike question asks about key-account customers. 06 rebuilds the
earlier kit's 300 key accounts from TPC-H by that kit's own rule (`KEY_ACCOUNTS = "rule"`: in six nations, customers
with at least 3 orders from mid-1994 to mid-1996, the first 10 per nation and segment by a fixed hash). On TPC-H SF100
it gives the same 300 customers. The rule needs no files. **Company names:** the earlier kit invented a name for every
TPC-H customer and supplier from seeded word lists. `_wordlists` builds those lists from the earlier kit's own code
(Faker 40.63.0), and 06 applies its name views (`pmod(xxhash64(key, salt), n)`) once, into `customer_names` and
`supplier_names`. Checked against the earlier kit's tables on SF100: 15,000,000 of 15,000,000 customer names and
1,000,000 of 1,000,000 supplier names identical, and the same 300 key accounts. `KEY_ACCOUNTS = "documents"`
takes the customers whose numbers the documents print instead (235 of the 300). To use the earlier kit's
`customer_ka` and `supplier_n` as they are, set `GRAPH_KIT_SCHEMA`.

To query them with ProGraph yourself, use the ProGraph-Search A1 mapping (`src/kit/a1/a1_mapping.yaml`) with two sources changed:

```yaml
sources:
  doc_fields: {table: "<catalog>.<schema>.doc_facts"}
  doc_lines:  {table: "<catalog>.<schema>.doc_facts_lines"}
```

Point `customer` and `supplier` at 06's `graph_customers` and `graph_suppliers` views (or the earlier kit's
`customer_ka` and `supplier_n`), and the rest at TPC-H. The strike question
("which key-account orders were in transit through the strike?") then works unchanged. On the test documents it
returned the earlier kit's 9 orders in 8.5 s on TPC-H SF100. `doc_facts` carries the row filter, so a reader sees the
facts only of documents they may read.

03b resolves **event facts and printed customer numbers**. `order_key` and `supp_key` stay NULL, as does `cust_key`
for a customer named but not numbered, and `doc_facts_lines` is empty;
the earlier kit's 05_resolve_to_keys resolves those from its customer and supplier name books. After changing
`FIELDS`, re-extract just the affected types with `REEXTRACT_TYPES` in 03.

## Say plainly (in a demo, and to reviewers)

- **Files are protected per volume, not per category or custom rule.** A `cui_basic` reader can open any file in the
  `cui_basic` volume by its path, PROPIN included. Categories and `custom_access` protect rows, chunks, fields and
  search results, not raw files.
- **With vector_search, the indexes leak similarity, not text:** a reader with SELECT on a level's index can probe
  scores of chunks in that level whose categories hide them. The sql backend has no such gap.
- **Some tables are protected by grants alone:** `reclass_log`, `_file_copies`, `clearance`, `level_rank`, the `chunks_<level>` tables
  (vector_search) and `_chunk_stage` (left only if 02 fails mid-way). 04 grants nobody SELECT on them; keep it so.
- **The landing volume keeps a copy of every file,** and `doc_files.source_path` shows readers where it is. Keep
  landing readable by the pipeline only.
- **A chunk raised by a marking is protected in `chunks` and search only.** The document's full text stays in
  `parsed_text` and in the file, at the document's level. For real protection, label the document itself higher.
- **Levels are ranked for simplicity.** CUI Basic and CUI Specified are handling categories rather than a strict
  hierarchy; if that matters, use separate levels with their own volumes and clearance rows.
- **No categories (or NULL) means no category restriction.** Readers need clearance for every category on a row.
- **`clearance` is the source of truth.** 04 only seeds it from `CLEARANCE` (rows already there win), so change
  access in the table, not by editing `_config`.
- **Reclassification is not instant:** until 05 finishes, a moved document's old copy still exists in its old
  volume. Rerun 05 until it reports nothing pending.

## FILE type notes (Beta, December 2026)

- **`copy_file` must store its result** from Databricks Runtime 19.18: in a SELECT it fails with "`copy_file` writes
  a file and is not allowed here", so the kit runs it in `INSERT INTO _file_copies ...` (`copy_files` in `_config`).
- **`copy_file`:** the argument is `if_file_exists` (`'error'`, `'overwrite'` or `'skip'`). The copy keeps the
  checksum (an ETag), which `05` uses to verify a move. `copy_file` returns the ETag in quotes (`ETAG:"…"`) and
  `to_file` without them (`ETAG:…`), so compare without the quotes.
- **Declare FILE columns:** a FILE column must be declared `FILE EXTERNAL` or `FILE MANAGED`. `CREATE TABLE AS
  SELECT` fails with one, and so does `INSERT ... VALUES (to_file(...))`. Create the table, then `INSERT ... SELECT`.
- **Missing files:** `to_file` and `CAST(f AS ...)` raise an error for a missing file; `try_to_file` and `try_cast`
  return NULL instead. Deleting a file doesn't update references to it, and nothing deletes files for you.
- **Aliases:** don't alias a table `f` when it is joined to a table with a FILE column named `f`; `f.doc_id` then
  resolves to a field of the FILE value.
