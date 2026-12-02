-- Date patterns that the default parser policy rejects instead of returning NULL:
SET LEGACY_TIME_PARSER_POLICY = CORRECTED;
-- Step 2c: field-level precision and recall of ai_extract against the gold fields (databricks).
-- predicted = a non-empty value came back; correct = it equals the gold value after normalisation
-- (ids: letters and digits, upper case; dates: any of the date forms the kit prints, to ISO; amounts: 2 decimals;
-- names: case-folded letters and digits). precision = correct / predicted, recall = correct / gold.
WITH j AS (
  SELECT g.doc_id, g.type, g.format, g.scanned, g.field, g.kind, g.gold, e.value,
         e.value IS NOT NULL AND trim(e.value) <> '' AND lower(trim(e.value)) NOT IN ('null', 'none', 'n/a') AS predicted,
         coalesce(CASE g.kind
      WHEN 'id' THEN upper(regexp_replace(trim(e.value), '[^A-Za-z0-9]', '')) = g.gold
      WHEN 'digits' THEN regexp_replace(regexp_extract(trim(e.value), '([0-9]{5,})', 1), '^0+', '') = g.gold
      WHEN 'int' THEN CAST(TRY_CAST(regexp_replace(trim(e.value), '[^0-9]', '') AS BIGINT) AS STRING) = g.gold
      WHEN 'amount' THEN CAST(TRY_CAST(regexp_replace(trim(e.value), '[^0-9.]', '') AS DECIMAL(18,2)) AS STRING) = g.gold
                      OR (g.format = 'edi x12' AND CAST(CAST(TRY_CAST(regexp_replace(trim(e.value), '[^0-9]', '') AS DECIMAL(20,0)) / 100 AS DECIMAL(18,2)) AS STRING) = g.gold)
      WHEN 'name' THEN regexp_replace(lower(trim(e.value)), '[^a-z0-9]', '') = g.gold
                    OR (length(regexp_replace(lower(trim(e.value)), '[^a-z0-9]', '')) >= 0.6 * length(g.gold) AND g.gold LIKE regexp_replace(lower(trim(e.value)), '[^a-z0-9]', '') || '%')
      WHEN 'date' THEN array_contains(array(CAST(CAST(try_to_timestamp(regexp_replace(trim(e.value), '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'yyyy-MM-dd') AS DATE) AS STRING), CAST(CAST(try_to_timestamp(regexp_replace(trim(e.value), '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'MMMM d, yyyy') AS DATE) AS STRING), CAST(CAST(try_to_timestamp(regexp_replace(trim(e.value), '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'MMM. d, yyyy') AS DATE) AS STRING), CAST(CAST(try_to_timestamp(regexp_replace(trim(e.value), '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'MMM d, yyyy') AS DATE) AS STRING), CAST(CAST(try_to_timestamp(regexp_replace(trim(e.value), '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'M/d/yyyy') AS DATE) AS STRING), CAST(CAST(try_to_timestamp(regexp_replace(trim(e.value), '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'd.M.yyyy') AS DATE) AS STRING), CAST(CAST(try_to_timestamp(regexp_replace(trim(e.value), '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'd/M/yyyy') AS DATE) AS STRING), CAST(CAST(try_to_timestamp(regexp_replace(trim(e.value), '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'yyyy/MM/dd') AS DATE) AS STRING), CAST(CAST(try_to_timestamp(regexp_replace(trim(e.value), '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'd MMMM yyyy') AS DATE) AS STRING), CAST(CAST(try_to_timestamp(regexp_replace(trim(e.value), '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4'), 'yyyyMMdd') AS DATE) AS STRING), CAST(CAST(try_to_timestamp(regexp_extract(trim(e.value), '([0-9]{1,2} [A-Za-z]{3} [0-9]{4})', 1), 'd MMM yyyy') AS DATE) AS STRING)), g.gold)
    END, false) AS correct
  FROM {kit}.extraction_gold g LEFT JOIN {kit}.extracted e ON e.doc_id = g.doc_id AND e.field = g.field),
k AS (SELECT *, predicted AND correct AS tp FROM j),
dims AS (
  SELECT 'type' AS dim, type AS val, * FROM k
  UNION ALL SELECT 'format', format, * FROM k
  UNION ALL SELECT 'subset', CASE WHEN scanned THEN 'scanned' ELSE 'not scanned' END, * FROM k
  UNION ALL SELECT 'all', 'all', * FROM k)
SELECT dim, val, count(*) AS gold_fields, count(*) FILTER (WHERE predicted) AS predicted, count(*) FILTER (WHERE tp) AS correct,
       round(count(*) FILTER (WHERE tp) / greatest(count(*) FILTER (WHERE predicted), 1), 3) AS prec,
       round(count(*) FILTER (WHERE tp) / count(*), 3) AS recall,
       array_join(slice(collect_list(doc_id || ':' || field || ' gold=' || gold || ' got=' || coalesce(value, 'NULL')) FILTER (WHERE NOT tp), 1, 10), ' | ') AS misses
FROM dims GROUP BY dim, val ORDER BY dim, val;
