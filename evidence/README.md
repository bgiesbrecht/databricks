# Execution evidence

Everything here was produced by running the build. It is committed as text so it can be read without access to the workspace.
Redactions are marked in place: `<workspace>` (workspace hostname/id), `<user>` (the builder's user name) and `<redacted-email>`.
No other edits were made to outputs.

| File | What it proves | Produced by |
|---|---|---|
| [`one_quote_journey.md`](one_quote_journey.md) | **Integration:** one quote traced with live queries through every layer, from raw file → bronze → silver (masked) → gold → ML score → AI note → Lakebase → analyst decision → UC history → Genie answer | `scripts/trace_quote_journey.py` |
| [`runs/job_run_summary.md`](runs/job_run_summary.md) | The full end-to-end Lakeflow Job (backfill) ran green: task list, results, durations | `scripts/export_run_evidence.py` |
| [`runs/setup_catalog.md`](runs/setup_catalog.md) | UC schemas, volume, PII mask function, region row-filter function and access map created | same, from the executed notebook |
| [`runs/generate_raw_data.md`](runs/generate_raw_data.md) | Synthetic extracts landed (files and rows per source), the planted defects, and the ground-truth profile of the problem | same |
| [`pipeline_run.md`](pipeline_run.md) | Lakeflow pipeline: update history, row counts per layer, **expectation pass/fail per rule**, incremental ingestion per update | `scripts/collect_evidence.py` (event log) |
| [`runs/semantic_layer.md`](runs/semantic_layer.md) | Job task that applies the governed metric view, and its yearly KPIs (the same numbers the app and Genie show) | exported notebook (task run on its own after being added to the job) |
| [`runs/train_cost_model.md`](runs/train_cost_model.md) | Baseline vs ridge vs XGBoost on a time-based hold-out, the promotion gate decision, UC registration with aliases, error by survey type | exported notebook |
| [`runs/score_and_explain.md`](runs/score_and_explain.md) | Open quotes scored by `@champion`, SHAP cost drivers, `ai_query` notes, the `MERGE` into the review queue, Lakebase sync triggered | exported notebook |
| [`runs/governance.md`](runs/governance.md) | Governed tags; **PII masked** for a non-member; row-filter outcomes per principal; effective grants (the app's service principal `0b936…` has none on silver); lineage from files to Lakebase | exported notebook |
| [`incremental_run/`](incremental_run) | Daily operation (`mode=incremental`): only new files ingested, retraining skipped, only new at-risk quotes sent to the LLM | `scripts/export_run_evidence.py` |
| [`lakebase.md`](lakebase.md) | Synced table online with matching row counts, Postgres query latency, decisions written by the app, Lakehouse Sync back to UC | `scripts/collect_evidence.py` |
| [`genie_transcripts.md`](genie_transcripts.md) | Six benchmark questions answered by the Genie Agent: text answer, generated SQL (uses the metric view) and result rows | `scripts/deploy_semantic_layer.py --benchmark` |
| [`app_api.md`](app_api.md) | The deployed Databricks App's API responses: health, KPIs, queue, quote detail, a decision write-back, a Genie question | captured from the running app |
