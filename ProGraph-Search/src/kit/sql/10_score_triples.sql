SET LEGACY_TIME_PARSER_POLICY = CORRECTED;
-- Step 3b: score the extracted triples against the ground truth (databricks).
-- strict: subject, predicate and object all equal after normalisation (IRIs case-folded; dates to ISO; numbers to 2 decimals;
-- names case-folded letters and digits). relaxed: the subject's class, the predicate and the object equal (a document's own
-- identifier such as LegalAction/DL-... is not printed, so only its class can be matched).
-- Recall is over restated and new triples; the fictional-entity bookkeeping rows are left out. An extracted triple that
-- matches nothing but names a fictional entity as the documents name it counts as correct; the rest are listed as invented.
WITH g AS (SELECT doc_id, kind, subject, predicate, object, regexp_replace(lower(subject), '[^a-z0-9/#-]', '') AS ns, split_part(subject, '/', 1) AS cls, coalesce(array(CAST(CAST(try_to_timestamp(regexp_replace(object, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'yyyy-MM-dd') AS DATE) AS STRING), CAST(CAST(try_to_timestamp(regexp_replace(object, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'MMMM d, yyyy') AS DATE) AS STRING), CAST(CAST(try_to_timestamp(regexp_replace(object, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'MMM. d, yyyy') AS DATE) AS STRING), CAST(CAST(try_to_timestamp(regexp_replace(object, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'MMM d, yyyy') AS DATE) AS STRING), CAST(CAST(try_to_timestamp(regexp_replace(object, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'M/d/yyyy') AS DATE) AS STRING), CAST(CAST(try_to_timestamp(regexp_replace(object, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'd.M.yyyy') AS DATE) AS STRING), CAST(CAST(try_to_timestamp(regexp_replace(object, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'd/M/yyyy') AS DATE) AS STRING), CAST(CAST(try_to_timestamp(regexp_replace(object, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'yyyy/MM/dd') AS DATE) AS STRING), CAST(CAST(try_to_timestamp(regexp_replace(object, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'd MMMM yyyy') AS DATE) AS STRING), CAST(CAST(try_to_timestamp(regexp_replace(object, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'yyyyMMdd') AS DATE) AS STRING), CAST(CAST(try_to_timestamp(regexp_extract(object, '([0-9]{1,2} [A-Za-z]{3} [0-9]{4})', 1), 'd MMM yyyy') AS DATE) AS STRING))[0], CAST(TRY_CAST(object AS DECIMAL(18,2)) AS STRING), regexp_replace(lower(object), '[^a-z0-9/#-]', '')) AS no
           FROM {kit}.ground_truth WHERE kind IN ('restated', 'new')),
fic AS (SELECT DISTINCT regexp_replace(lower(object), '[^a-z0-9]', '') AS name FROM {kit}.ground_truth WHERE predicate = 'fictionalName'),
x AS (SELECT doc_id, subject, predicate, object, regexp_replace(lower(subject), '[^a-z0-9/#-]', '') AS ns, split_part(subject, '/', 1) AS cls, coalesce(array(CAST(CAST(try_to_timestamp(regexp_replace(object, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'yyyy-MM-dd') AS DATE) AS STRING), CAST(CAST(try_to_timestamp(regexp_replace(object, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'MMMM d, yyyy') AS DATE) AS STRING), CAST(CAST(try_to_timestamp(regexp_replace(object, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'MMM. d, yyyy') AS DATE) AS STRING), CAST(CAST(try_to_timestamp(regexp_replace(object, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'MMM d, yyyy') AS DATE) AS STRING), CAST(CAST(try_to_timestamp(regexp_replace(object, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'M/d/yyyy') AS DATE) AS STRING), CAST(CAST(try_to_timestamp(regexp_replace(object, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'd.M.yyyy') AS DATE) AS STRING), CAST(CAST(try_to_timestamp(regexp_replace(object, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'd/M/yyyy') AS DATE) AS STRING), CAST(CAST(try_to_timestamp(regexp_replace(object, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'yyyy/MM/dd') AS DATE) AS STRING), CAST(CAST(try_to_timestamp(regexp_replace(object, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'd MMMM yyyy') AS DATE) AS STRING), CAST(CAST(try_to_timestamp(regexp_replace(object, '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'yyyyMMdd') AS DATE) AS STRING), CAST(CAST(try_to_timestamp(regexp_extract(object, '([0-9]{1,2} [A-Za-z]{3} [0-9]{4})', 1), 'd MMM yyyy') AS DATE) AS STRING))[0], CAST(TRY_CAST(object AS DECIMAL(18,2)) AS STRING), regexp_replace(lower(object), '[^a-z0-9/#-]', '')) AS no
      FROM {kit}.triples_extracted WHERE subject IS NOT NULL AND predicate IS NOT NULL AND object IS NOT NULL),
gm AS (SELECT g.doc_id, g.kind, g.subject, g.predicate, g.object,
              count(CASE WHEN x.ns = g.ns THEN 1 END) > 0 AS strict_hit, count(x.doc_id) > 0 AS relaxed_hit
       FROM g LEFT JOIN x ON x.doc_id = g.doc_id AND x.cls = g.cls AND x.predicate = g.predicate AND x.no = g.no
       GROUP BY g.doc_id, g.kind, g.subject, g.predicate, g.object),
xm1 AS (SELECT x.doc_id, x.subject, x.predicate, x.object,
               count(CASE WHEN g.ns = x.ns THEN 1 END) > 0 AS strict_ok, count(g.doc_id) > 0 AS relaxed_ok
        FROM x LEFT JOIN g ON g.doc_id = x.doc_id AND g.cls = x.cls AND g.predicate = x.predicate AND g.no = x.no
        GROUP BY x.doc_id, x.subject, x.predicate, x.object),
xm AS (SELECT xm1.doc_id, xm1.subject, xm1.predicate, xm1.object, xm1.strict_ok, xm1.relaxed_ok, count(fic.name) > 0 AS fictional_named
       FROM xm1 LEFT JOIN fic ON fic.name <> '' AND (regexp_replace(lower(xm1.object), '[^a-z0-9]', '') = fic.name
                                                  OR regexp_replace(lower(xm1.subject), '[^a-z0-9]', '') LIKE '%' || fic.name)
       GROUP BY xm1.doc_id, xm1.subject, xm1.predicate, xm1.object, xm1.strict_ok, xm1.relaxed_ok)
SELECT 'recall ' || kind AS measure, count(*) AS n, count(*) FILTER (WHERE strict_hit) AS strict, count(*) FILTER (WHERE relaxed_hit) AS relaxed,
       round(count(*) FILTER (WHERE strict_hit) / count(*), 3) AS strict_rate, round(count(*) FILTER (WHERE relaxed_hit) / count(*), 3) AS relaxed_rate,
       array_join(slice(collect_list(doc_id || ' ' || subject || ' ' || predicate || ' ' || object) FILTER (WHERE NOT relaxed_hit), 1, 10), ' | ') AS examples
FROM gm GROUP BY kind
UNION ALL
SELECT 'precision', count(*), count(*) FILTER (WHERE strict_ok OR fictional_named), count(*) FILTER (WHERE relaxed_ok OR fictional_named),
       round(count(*) FILTER (WHERE strict_ok OR fictional_named) / greatest(count(*), 1), 3),
       round(count(*) FILTER (WHERE relaxed_ok OR fictional_named) / greatest(count(*), 1), 3),
       array_join(slice(collect_list(doc_id || ' ' || subject || ' ' || predicate || ' ' || object) FILTER (WHERE NOT (relaxed_ok OR fictional_named)), 1, 10), ' | ')
FROM xm
ORDER BY measure;

-- The invented triples in full (extracted, matching no ground-truth triple even relaxed, naming no fictional entity).
-- Many are true statements the ground truth does not record (addresses, terms); read them before calling them errors.
-- SELECT doc_id, subject, predicate, object FROM xm WHERE NOT (relaxed_ok OR fictional_named) ORDER BY doc_id;
