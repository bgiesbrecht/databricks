# secure_docs: secure document search with the FILE type

Six notebooks, no other files: no wheels, no parquet, no package downloads. Settings live in `_config`, and each step
pulls them in with `%run ./_config`. Bring your own documents and a `labels.csv`.

| Notebook | Does |
|---|---|
| `_config` | settings (catalog, schema, levels, clearance, fields, search) and shared helpers |
| `01_load_and_parse` | creates the schema and volumes; copies each new labelled file into its level's volume; `doc_files` (a `FILE EXTERNAL` reference with level and categories); parses the text into `parsed_text` |
| `02_chunks_and_index` | labelled chunks (never less restricted than the document); embeddings; one Vector Search index per level |
| `03_extract_fields` | `ai_extract` of the fields per document type (`FIELDS` in `_config`) into `doc_fields` |
| `04_security` | `level_rank`, `clearance`, `can_read`, `custom_access` (your rules), row filters, grants (printed unless `APPLY_GRANTS`), an audit and a search check |
| `05_reclassify` | applies changed labels in either direction: copy the file, check its checksum, update the reference, then delete the old copy; moves the chunks between indexes; `reclass_log` |

## Requirements

- Unity Catalog, and a workspace admin who has turned on the **File type** preview (Settings, Previews). It can take
  a few minutes to take effect.
- Serverless notebooks with **Environment version 6 or later**, or Databricks Runtime 18 LTS or later. Set the
  version in each notebook's Environment panel, or in the job.
- `ai_parse_document`, `ai_extract` and `ai_query`, plus the embedding endpoint (`databricks-gte-large-en` by default).
- A Vector Search endpoint; `02` creates it if missing.
- Privileges for whoever runs the pipeline: create schemas, volumes, tables and functions in the catalog. Readers
  need CAN QUERY on the embedding endpoint to search.

## Run it

1. Edit `_config`: at least `CATALOG`, `SCHEMA`, `LEVELS`, `CLEARANCE`, `READERS_GROUP` and `FIELDS`.
2. Run `01_load_and_parse` once. It creates the volumes, then stops and tells you where to upload.
3. Upload the documents to `/Volumes/<catalog>/<schema>/landing/files/` (any folder layout), and `labels.csv` to
   `/Volumes/<catalog>/<schema>/landing/labels.csv`.
4. Run `01` → `02` → `03` → `04`. Check the grants `04` prints, then set `APPLY_GRANTS = True` and rerun `04`, or run
   them yourself.
5. When labels change, edit `labels.csv` and run `05_reclassify`.

`labels.csv`:

```
path,level,categories,type,doc_id
invoices/inv-001.pdf,public,,invoice,
news/item-007.html,cui_basic,PROPIN,news_item,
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
| Index grants | which levels can be searched | SELECT on `chunks_<level>_idx`. The indexes hold only an opaque id and the vector, so a hit's text comes only through the row-filtered `chunks` |

**What we tested.** We ran these as a service principal cleared for `cui_basic` without the PROPIN category, in a
test workspace:
- **Rows:** in all four tables, it saw only public rows and the `cui_basic` rows without PROPIN.
- **Files:** it was denied files in the `cui_specified` volume, and the index feed tables.
- **Search:** it was denied the `cui_specified` index. The other indexes returned ids only; asking for text failed
  (`Requested columns to fetch are not present in index`). Of its 9 `cui_basic` hits, only the 4 without PROPIN came
  back through `chunks`.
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
- The pipeline principal gets a `clearance` row for everything (`*`), because it must see every row to merge and
  update it.

## FILE type notes (Beta, December 2026)

- **`copy_file`:** the argument is `if_file_exists` (`'error'`, `'overwrite'` or `'skip'`). The copy keeps the
  checksum (an ETag), which `05` uses to verify a move.
- **Declare FILE columns:** a FILE column must be declared `FILE EXTERNAL` or `FILE MANAGED`. `CREATE TABLE AS
  SELECT` fails with one, and so does `INSERT ... VALUES (to_file(...))`. Create the table, then `INSERT ... SELECT`.
- **Missing files:** `to_file` and `CAST(f AS ...)` raise an error for a missing file; `try_to_file` and `try_cast`
  return NULL instead. Deleting a file doesn't update references to it, and nothing deletes files for you.
- **Aliases:** don't alias a table `f` when it is joined to a table with a FILE column named `f`; `f.doc_id` then
  resolves to a field of the FILE value.
