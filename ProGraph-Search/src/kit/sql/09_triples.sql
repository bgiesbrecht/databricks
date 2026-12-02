-- Step 3a: triple extraction with ai_query. Replace databricks-claude-sonnet-4-5 with a chat model the workspace serves
-- (default databricks-claude-sonnet-4-5; any FMAPI model listed under Serving works). The prompt is in prompts/triple_prompt.txt;
-- this script reads it from the Volume so the SQL and the prompt stay in step.
CREATE OR REPLACE TEMPORARY VIEW triple_prompt AS
SELECT value AS prompt FROM read_files('{volume}/prompts/triple_prompt.txt', format => 'text', wholeText => true);

CREATE OR REPLACE TABLE {kit}.triples_raw AS
SELECT p.doc_id, ai_query('databricks-claude-sonnet-4-5', concat(tp.prompt, p.text),
                          modelParameters => named_struct('max_tokens', 4000, 'temperature', 0.0)) AS response
FROM {kit}.parsed_text p CROSS JOIN triple_prompt tp;

CREATE OR REPLACE TABLE {kit}.triples_extracted AS
SELECT doc_id, t.subject, t.predicate, t.object
FROM {kit}.triples_raw
LATERAL VIEW explode(from_json(regexp_extract(response, '(?s)\\[.*\\]', 0), 'array<struct<subject:string,predicate:string,object:string>>')) x AS t;
