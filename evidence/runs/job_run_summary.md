# Job run evidence: `[dev <user>] northstar-quote-intelligence-e2e`

* Run id: `532253716736097` · result: **SUCCESS**
* Started 2026-11-25 23:24:24 UTC, ended 2026-11-25 23:32:21 UTC
* Parameters: `{"catalog": "relocation_demo", "mode": "backfill", "as_of": "2026-11-20"}`

| Task | Result | Duration | Evidence |
|---|---|---|---|
| `setup_catalog` | SUCCESS | 44s | [setup_catalog.md](setup_catalog.md) |
| `generate_raw_data` | SUCCESS | 25s | [generate_raw_data.md](generate_raw_data.md) |
| `ingest_pipeline` | SUCCESS | 82s | see [pipeline_run.md](../pipeline_run.md) |
| `train_cost_model` | SUCCESS | 63s | [train_cost_model.md](train_cost_model.md) |
| `score_and_explain` | SUCCESS | 207s | [score_and_explain.md](score_and_explain.md) |
| `governance` | SUCCESS | 53s | [governance.md](governance.md) |
