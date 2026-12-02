-- Step 4a: chunk every document's parsed text into pieces of about 300 words (Databricks SQL).
-- Change data feed is on so a Delta Sync vector index can follow the table.
CREATE OR REPLACE TABLE {kit}.chunks (chunk_id STRING, doc_id STRING, type STRING, chunk_no INT, text STRING)
TBLPROPERTIES (delta.enableChangeDataFeed = true);

INSERT INTO {kit}.chunks
SELECT concat(w.doc_id, '#', CAST(i AS STRING)), w.doc_id, d.type, i, array_join(slice(w.words, i * 300 + 1, 300), ' ')
FROM (SELECT doc_id, split(trim(regexp_replace(text, '\\s+', ' ')), ' ') AS words FROM {kit}.parsed_text) w
JOIN {kit}.documents d ON d.doc_id = w.doc_id
LATERAL VIEW explode(sequence(0, CAST(ceil(size(w.words) / 300.0) AS INT) - 1)) s AS i;

SELECT type, count(DISTINCT doc_id) AS docs, count(*) AS chunks FROM {kit}.chunks GROUP BY type ORDER BY type;
