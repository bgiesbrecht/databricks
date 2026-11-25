# Job run evidence: `[dev <user>] northstar-quote-intelligence-e2e`

* Run id: `1108905972433264` · result: **SUCCESS**
* Started 2026-11-25 23:33:50 UTC, ended 2026-11-25 23:38:47 UTC
* Parameters: `{"catalog": "relocation_demo", "mode": "incremental", "as_of": "2026-11-20"}`

| Task | Result | Duration | Evidence |
|---|---|---|---|
| `setup_catalog` | SUCCESS | 42s | [setup_catalog.md](setup_catalog.md) |
| `generate_raw_data` | SUCCESS | 21s | [generate_raw_data.md](generate_raw_data.md) |
| `ingest_pipeline` | SUCCESS | 82s | see [pipeline_run.md](../pipeline_run.md) |
| `retrain_check` | SUCCESS | 1s |  |
| `train_cost_model` | EXCLUDED | 0s |  |
| `score_and_explain` | SUCCESS | 97s | [score_and_explain.md](score_and_explain.md) |
| `governance` | SUCCESS | 51s | [governance.md](governance.md) |
