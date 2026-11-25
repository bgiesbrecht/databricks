# Lakeflow pipeline run evidence: `northstar-moves-pipeline`

Collected by `scripts/collect_evidence.py` from the pipeline's event log and the tables it maintains.

## Update history (most recent first)

| update_id | state | cause | full_refresh | created |
|---|---|---|---|---|
| 4930a159 | COMPLETED | JOB_TASK | False | 2026-11-25 23:34 UTC |
| 5e50d2d8 | COMPLETED | JOB_TASK | False | 2026-11-25 23:25 UTC |
| 2d317e39 | COMPLETED | API_CALL | False | 2026-11-25 22:38 UTC |
| 7d49a17c | FAILED | API_CALL | False | 2026-11-25 22:36 UTC |
| e3de1898 | FAILED | RETRY_ON_FAILURE | False | 2026-11-25 22:29 UTC |
| 26630044 | FAILED | RETRY_ON_FAILURE | False | 2026-11-25 22:26 UTC |
| 9b21a5d0 | FAILED | RETRY_ON_FAILURE | False | 2026-11-25 22:25 UTC |
| f054bbac | FAILED | RETRY_ON_FAILURE | False | 2026-11-25 22:24 UTC |
| bc218805 | FAILED | RETRY_ON_FAILURE | False | 2026-11-25 22:24 UTC |
| 0115d5c1 | FAILED | JOB_TASK | False | 2026-11-25 22:23 UTC |

Earlier failed updates are kept on purpose: they show the two fixes made during the build (an expectation view that had to be streaming, and fully qualified UC function names for the mask and row filter).

## Rows per table after the latest update

| table_name | row_count |
|---|---|
| silver_moves | 84085 |
| silver_fuel_index | 152 |
| gold_move_economics | 81867 |
| gold_open_quotes | 1716 |
| gold_branch_weekly | 44155 |
| bronze_moves | 84930 |
| bronze_quotes | 84676 |
| bronze_job_actuals | 82850 |
| bronze_fuel_index | 152 |
| silver_quotes | 84507 |
| silver_job_actuals | 82606 |
| dim_branches | 24 |
| dim_estimators | 75 |

`bronze_moves` minus `silver_moves` = rows dropped by expectations plus duplicate CRM sends collapsed by AUTO CDC.

## Data-quality expectations: passed and failed records per rule (all updates)

| dataset | expectation | passed | failed |
|---|---|---|---|
| moves_validated | geocoded_distance | 84761 | 169 |
| moves_validated | known_survey_type | 84930 | 0 |
| moves_validated | move_after_book | 84930 | 0 |
| moves_validated | move_id_present | 84930 | 0 |
| moves_validated | surveyed_weight | 84508 | 422 |
| silver_fuel_index | plausible_diesel | 456 | 0 |
| silver_job_actuals | actuals_has_move | 82850 | 0 |
| silver_job_actuals | cost_posted | 82769 | 81 |
| silver_job_actuals | payroll_posted | 82687 | 163 |
| silver_job_actuals | plausible_weight | 82850 | 0 |
| silver_quotes | cost_estimate_set | 84676 | 0 |
| silver_quotes | priced_quote | 84507 | 169 |
| silver_quotes | quote_has_move | 84676 | 0 |
| silver_quotes | sane_discount | 84676 | 0 |

Every planted defect class from `01_generate_raw_data.py` is caught: missing survey weight, ungeocoded distance, zero-priced draft quotes, unposted payroll and unposted cost.

## Incremental ingestion: rows written per flow, per update

| update_id | started | bronze_moves | bronze_quotes | bronze_job_actuals | moves_validated |
|---|---|---|---|---|---|
| 4930a159 | 2026-11-25T23:35:27.375Z | 33 | 33 | 48 | 33 |
| 2d317e39 | 2026-11-25T22:38:30.092Z | 84897 | 84643 | 82802 | 84306 |

The first successful update loads the full history. The `mode=incremental` update ingests only the next day's newly landed files (33 bookings, 33 quotes, 48 actuals). Auto Loader skips files it has already processed.

