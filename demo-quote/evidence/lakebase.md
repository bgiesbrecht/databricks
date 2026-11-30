# Lakebase evidence: operational serving and the decision loop

Collected by `scripts/collect_evidence.py`. Postgres queries run against the Lakebase endpoint with an OAuth token; latencies are client-measured from a laptop (the app, running in-region, sees about 40–50 ms per request including connection setup).

## 1. Synced table: Unity Catalog → Postgres

* Synced table `relocation_demo.intel_serving.quote_review_queue` ← source `relocation_demo.intel.quote_review_queue` (primary key `quote_id`)
* Scheduling policy: `TRIGGERED`, driven by Change Data Feed. The scoring task triggers a refresh after its `MERGE`.
* Status: `SYNCED_TABLE_ONLINE_NO_PENDING_UPDATE`
* Last sync: `{'delta_table_sync_info': {'delta_commit_time': '2026-11-25T23:37:45.564Z', 'delta_commit_version': 6}, 'sync_end_time': '2026-11-25T23:38:13.648323Z', 'sync_start_time': '2026-11-25T23:38:12.847071Z'}`

Rows in the Delta source: **557**. Rows in Postgres:

| rows_in_postgres | high | medium |
|---|---|---|
| 557 | 232 | 325 |

_query time 158.9 ms_

## 2. The app's hot path: the ranked review queue (point query by tier)

| quote_id | branch_name | survey_type | quoted | predicted_cost | pred_margin_pct | recommended |
|---|---|---|---|---|---|---|
| Q-0084662 | Northstar Pittsburgh | virtual_video | 25359.0 | 24361.0 | 3.9 | 31638.0 |
| Q-0084141 | Northstar Phoenix | phone | 11792.0 | 14444.0 | -22.5 | 18758.0 |
| Q-0083529 | Northstar San Francisco Bay | virtual_video | 24090.0 | 24686.0 | -2.5 | 32060.0 |
| Q-0080333 | Northstar Houston | phone | 14685.0 | 15708.0 | -7.0 | 20400.0 |
| Q-0084580 | Northstar Pittsburgh | in_home | 13317.0 | 13928.0 | -4.6 | 18089.0 |

_query time 78.5 ms_

## 3. Analyst decisions written by the app (Postgres table owned by the app's service principal)

| decision_id | quote_id | action | quoted_price | final_price | model_version | analyst | decided_at |
|---|---|---|---|---|---|---|---|
| 1 | Q-0084141 | reprice | 11791.51 | 17500.00 | 1 | <redacted-email> | 2026-11-25 23:09:52.762157+00:00 |
| 2 | Q-0083529 | escalate | 24089.52 | 24089.52 | 1 | <redacted-email> | 2026-11-25 23:09:52.908003+00:00 |
| 3 | Q-0080333 | reprice | 14684.70 | 20400.22 | 1 | <redacted-email> | 2026-11-25 23:09:53.034257+00:00 |
| 4 | Q-0084662 | keep_price | 25359.44 | 25359.44 | 2 | <redacted-email> | 2026-11-25 23:41:02.772658+00:00 |
| 5 | Q-0084662 | escalate | 25359.44 | 25359.44 | 2 | <redacted-email> | 2026-11-25 23:41:31.115474+00:00 |
| 6 | Q-0084141 | reprice | 11791.51 | 17500.00 | 2 | <redacted-email> | 2026-11-30 18:08:17.967243+00:00 |

_query time 81.5 ms_

| table_name | replica_identity |
|---|---|
| quote_decisions | full |

_query time 79.6 ms_

| status | status_detail | committed_lsn |
|---|---|---|
| STREAMING |  | 0/27E7340 |

_query time 78.3 ms_

## 4. Lakehouse Sync: the same decisions, back in Unity Catalog as CDC history

| _pg_change_type | decision_id | quote_id | action | quoted_price | final_price | analyst | decided_at | _timestamp |
|---|---|---|---|---|---|---|---|---|
| insert | 1 | Q-0084141 | reprice | 11791.51 | 17500.00 | <redacted-email> | 2026-11-25T23:09:52.762Z | 2026-11-25T23:20:56.611 |
| insert | 2 | Q-0083529 | escalate | 24089.52 | 24089.52 | <redacted-email> | 2026-11-25T23:09:52.908Z | 2026-11-25T23:20:56.611 |
| insert | 3 | Q-0080333 | reprice | 14684.70 | 20400.22 | <redacted-email> | 2026-11-25T23:09:53.034Z | 2026-11-25T23:20:56.611 |
| insert | 4 | Q-0084662 | keep_price | 25359.44 | 25359.44 | <redacted-email> | 2026-11-25T23:41:02.772Z | 2026-11-25T23:41:03.277 |
| insert | 5 | Q-0084662 | escalate | 25359.44 | 25359.44 | <redacted-email> | 2026-11-25T23:41:31.115Z | 2026-11-25T23:41:31.126 |
| insert | 6 | Q-0084141 | reprice | 11791.51 | 17500.00 | <redacted-email> | 2026-11-30T18:08:17.967Z | 2026-11-30T18:08:18.435 |

From here Genie answers "how much did repricing add?" (see `genie_transcripts.md`), and the decisions are available as labels for the next model version.

