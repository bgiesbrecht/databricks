# Databricks notebook source
# MAGIC %md
# MAGIC # 03b Resolve facts to keys: the extracted strings become TPC-H keys and dates, for ProGraph
# MAGIC
# MAGIC `doc_fields` (03) holds what each document says, as text: `country = Germany`, `start date of the event =
# MAGIC 12.06.1995`. A graph query needs keys and dates. This notebook writes `doc_facts`, one row per document:
# MAGIC
# MAGIC | fact | from (`FACT_ROLES` in `_config`) | rule | for example |
# MAGIC |---|---|---|---|
# MAGIC | `event_type` | `event type` | the first of `EVENT_TYPES` the text contains, else the text lower-cased; some types are an event themselves (`TYPE_EVENT`) | `strike by dock workers…` → `strike` |
# MAGIC | `event_nation_key` | `country` | `upper(trim(text))`, through `COUNTRY_ALIASES`, matched to `n_name` in `NATION_TABLE` | `Germany` → `7` |
# MAGIC | `event_start`, `event_end`, `effective_date`, `doc_date` | the date fields | `parse_date`: the first of 11 formats that fits | `12.06.1995` → `1995-06-12` |
# MAGIC | `port`, `material` | as named | kept as text | `Hamburg` |
# MAGIC | `cust_key` | `customer number`, `account number` | digits only, kept if TPC-H `customer` has that `c_custkey` | `acct 08950316` → `8950316` |
# MAGIC
# MAGIC When several fields give the same fact, the lowest priority number wins (`start date of the event` before `date of
# MAGIC the event`).
# MAGIC
# MAGIC **For ProGraph.** `doc_facts` has the columns of the Document node in the ProGraph-Search A1 mapping
# MAGIC (`src/kit/a1/a1_mapping.yaml`), so a SPARQL query over the event facts works unchanged once the mapping's
# MAGIC `doc_fields` source names this table and `doc_lines` names `doc_facts_lines`. This notebook resolves the **event
# MAGIC facts and printed customer numbers**: `order_key` and `supp_key` stay NULL, a customer named but not numbered
# MAGIC gets no `cust_key` (the earlier kit matched names against name books from its parquet files), and
# MAGIC `doc_facts_lines` is empty.
# MAGIC
# MAGIC **Security.** `doc_facts` carries each document's level and categories; 04 puts the same row filter on it. Run 04
# MAGIC after this notebook the first time.

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

spark.sql("SET LEGACY_TIME_PARSER_POLICY = CORRECTED")   # a date form that does not fit gives NULL, not an error
# The earlier kit's date parser: two-digit years are read as 19xx; then the forms the documents print.
fmts = ["yyyy-MM-dd", "MMMM d, yyyy", "MMM. d, yyyy", "MMM d, yyyy", "M/d/yyyy", "d.M.yyyy", "d/M/yyyy", "yyyy/MM/dd",
        "d MMMM yyyy", "yyyyMMdd"]
four = r"regexp_replace(trim(s), '^([0-9]{1,2})([/.])([0-9]{1,2})[/.]([0-9]{2})$', '$1$2$3$2' || '19$4')"
spark.sql("CREATE OR REPLACE TEMPORARY FUNCTION parse_date(s STRING) RETURNS DATE RETURN coalesce(" +
          ", ".join(f"CAST(try_to_timestamp({four}, '{f}') AS DATE)" for f in fmts) +
          ", CAST(try_to_timestamp(regexp_extract(s, '([0-9]{1,2} [A-Za-z]{3} [0-9]{4})', 1), 'd MMM yyyy') AS DATE))")

spark.createDataFrame(FACT_ROLES, "type STRING, field STRING, role STRING, prio INT").createOrReplaceTempView("fact_roles")
spark.createDataFrame([(k.upper(), v.upper()) for k, v in COUNTRY_ALIASES.items()] or [("", "")],
                      "alias STRING, n_name STRING").createOrReplaceTempView("country_aliases")
event_case = "CASE " + " ".join(f"WHEN lower(v.event_type) LIKE {sql_str('%' + e.lower() + '%')} THEN {sql_str(e.lower())}"
                                for e in EVENT_TYPES) + " ELSE nullif(lower(trim(v.event_type)), '') END"
type_case = ("CASE d.type " + " ".join(f"WHEN {sql_str(t)} THEN {sql_str(e)}" for t, e in TYPE_EVENT.items()) + " END"
             if TYPE_EVENT else "CAST(NULL AS STRING)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## One value per document and fact, then resolved

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TEMPORARY VIEW fact_values AS
SELECT doc_id, role, min_by(value, prio) AS value FROM (
  SELECT f.doc_id, r.role, r.prio, trim(f.value) AS value
  FROM {S}.doc_fields f JOIN fact_roles r ON (r.type = f.type OR r.type = '*') AND r.field = f.field
  WHERE f.value IS NOT NULL AND trim(f.value) <> '' AND lower(trim(f.value)) NOT IN ('null', 'none', 'n/a', 'not stated'))
GROUP BY doc_id, role""")

spark.sql(f"""
CREATE OR REPLACE TEMPORARY VIEW new_facts AS
WITH v AS (
  SELECT doc_id,
         max(value) FILTER (WHERE role = 'event_type') AS event_type, max(value) FILTER (WHERE role = 'country') AS country,
         max(value) FILTER (WHERE role = 'port') AS port, max(value) FILTER (WHERE role = 'event_start') AS event_start,
         max(value) FILTER (WHERE role = 'event_end') AS event_end, max(value) FILTER (WHERE role = 'effective_date') AS effective_date,
         max(value) FILTER (WHERE role = 'material') AS material, max(value) FILTER (WHERE role = 'doc_date') AS doc_date,
         max(value) FILTER (WHERE role = 'cust_no') AS cust_no, max(value) FILTER (WHERE role = 'cust_name') AS cust_name
  FROM fact_values GROUP BY doc_id)
SELECT d.doc_id, d.level, d.categories, d.type AS doc_type,
       parse_date(v.doc_date) AS doc_date, CAST(NULL AS STRING) AS title, CAST(NULL AS STRING) AS doc_number,
       CAST(NULL AS DECIMAL(12,2)) AS amount, CAST(NULL AS DECIMAL(12,2)) AS amount_claimed,
       coalesce({type_case}, {event_case}) AS event_type,
       n.n_nationkey AS event_nation_key, v.country AS country_printed_as, v.port,
       parse_date(v.event_start) AS event_start, parse_date(v.event_end) AS event_end,
       v.material, CAST(NULL AS STRING) AS brand, CAST(NULL AS DATE) AS period_from, CAST(NULL AS DATE) AS period_to,
       parse_date(v.effective_date) AS effective_date, CAST(NULL AS DATE) AS deadline,
       CAST(NULL AS STRING) AS carrier, CAST(NULL AS STRING) AS vessel, CAST(NULL AS STRING) AS complaint_code,
       CAST(NULL AS STRING) AS complaint, CAST(NULL AS STRING) AS sentiment, CAST(NULL AS STRING) AS reason,
       CAST(NULL AS BIGINT) AS order_key, CAST(NULL AS STRING) AS order_method,
       c.c_custkey AS cust_key, CASE WHEN c.c_custkey IS NOT NULL THEN 'printed key' END AS cust_method,
       v.cust_no AS cust_no_printed_as, v.cust_name AS cust_name_printed_as,
       CAST(NULL AS BIGINT) AS supp_key, CAST(NULL AS STRING) AS supp_method
FROM {S}.doc_files d LEFT JOIN v USING (doc_id)
LEFT JOIN country_aliases a ON a.alias = upper(trim(v.country))
LEFT JOIN {NATION_TABLE} n ON n.n_name = coalesce(a.n_name, upper(trim(v.country)))
LEFT JOIN {TPCH_SCHEMA}.customer c ON c.c_custkey = TRY_CAST(nullif(regexp_replace(v.cust_no, '[^0-9]', ''), '') AS BIGINT)""")

# MERGE, so the row filter 04 puts on doc_facts stays in place.
spark.sql(f"CREATE TABLE IF NOT EXISTS {S}.doc_facts AS SELECT * FROM new_facts WHERE false")
have = set(spark.table(f"{S}.doc_facts").columns)   # a doc_facts from an earlier version: add the new columns
for f in spark.table("new_facts").schema.fields:
    if f.name not in have:
        spark.sql(f"ALTER TABLE {S}.doc_facts ADD COLUMNS ({f.name} {f.dataType.simpleString()})")
display(spark.sql(f"""
MERGE INTO {S}.doc_facts t USING new_facts s ON t.doc_id = s.doc_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE THEN DELETE"""))
spark.sql(f"""CREATE TABLE IF NOT EXISTS {S}.doc_facts_lines (doc_id STRING, printed_as STRING, l_orderkey BIGINT,
              l_linenumber INT, resolved BOOLEAN, method STRING)
              COMMENT 'Empty: line references are not resolved by 03b (the A1 mapping reads it as doc_lines)'""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check: what resolved, and what did not

# COMMAND ----------

display(spark.sql(f"""
SELECT doc_type, count(*) AS docs, count(event_type) AS event_type, count(event_nation_key) AS nation_key,
       count_if(country_printed_as IS NOT NULL AND event_nation_key IS NULL) AS country_not_matched,
       count(event_start) AS event_start, count(event_end) AS event_end, count(doc_date) AS doc_date,
       count(cust_no_printed_as) AS cust_number, count(cust_key) AS cust_key
FROM {S}.doc_facts GROUP BY doc_type
HAVING count(event_type) + count(event_nation_key) + count(event_start) + count(cust_no_printed_as) > 0
ORDER BY doc_type"""))
unmatched = spark.sql(f"""SELECT country_printed_as, count(*) AS docs FROM {S}.doc_facts
  WHERE country_printed_as IS NOT NULL AND event_nation_key IS NULL GROUP BY 1 ORDER BY 2 DESC""")
if unmatched.count():
    print("Countries that matched no nation; add them to COUNTRY_ALIASES in _config:")
    display(unmatched)
display(spark.sql(f"""SELECT f.doc_id, f.level, f.event_type, f.event_nation_key, n.n_name, f.country_printed_as, f.port,
       f.event_start, f.event_end FROM {S}.doc_facts f LEFT JOIN {NATION_TABLE} n ON n.n_nationkey = f.event_nation_key
WHERE f.event_type IS NOT NULL ORDER BY f.doc_id LIMIT 20"""))
print("Next: 04_security (it puts the row filter on doc_facts)")
