-- Step 2a: parse every document file in the Volume into text (Databricks SQL, a notebook cell each).
-- PDFs (including the scans) and DOCX go through ai_parse_document; e-mail, HTML and EDI files are text already.
CREATE OR REPLACE TABLE {kit}.parsed AS
SELECT regexp_extract(path, '([^/]+)\\.(pdf|docx)$', 1) AS doc_id, path, ai_parse_document(content) AS parsed
FROM read_files('{volume}/docs/', format => 'binaryFile', recursiveFileLookup => true)
WHERE path RLIKE '\\.(pdf|docx)$';

-- The parsed form's elements, joined in reading order. to_json/from_json reads the output whether the
-- runtime returns a VARIANT or a STRUCT. If ai_parse_document's schema differs on your runtime, adjust the path here.
CREATE OR REPLACE TABLE {kit}.parsed_text AS
SELECT doc_id, array_join(transform(from_json(to_json(parsed), 'struct<document:struct<elements:array<struct<content:string>>>>').document.elements,
                                    e -> e.content), '\n\n') AS text, 'ai_parse_document' AS via
FROM {kit}.parsed
UNION ALL
SELECT regexp_extract(_metadata.file_path, '([^/]+)\\.(eml|html|x12)$', 1) AS doc_id,
       CASE WHEN _metadata.file_path LIKE '%.html' THEN regexp_replace(value, '<[^>]+>', ' ') ELSE value END AS text, 'text file' AS via
FROM read_files('{volume}/docs/', format => 'text', wholeText => true, recursiveFileLookup => true)
WHERE _metadata.file_path RLIKE '\\.(eml|html|x12)$';

-- Check: every document has text (expect 107 rows, none empty).
SELECT d.type, count(*) AS docs, count(p.doc_id) AS parsed, count(*) FILTER (WHERE length(p.text) < 50) AS nearly_empty
FROM {kit}.documents d LEFT JOIN {kit}.parsed_text p USING (doc_id) GROUP BY d.type ORDER BY d.type;
