# Design decisions

Every significant choice in this build, why it was made, and what was considered instead. Each one is open to challenge,
so they are listed here to be reviewed, changed or defended.

## Problem framing

| # | Decision | Why | Alternatives considered |
|---|---|---|---|
| P1 | **Customer: a national household-goods mover** (fictional Northstar Moving & Storage, ~28k moves and ~$140M revenue a year) | Movers price before they know their cost. A binding quote is written from a survey weeks before the truck arrives, so quote accuracy *is* margin. The problem is industry-specific, measurable in dollars, and the data journey is real: CRM → estimating → dispatch/payroll → finance. | Freight brokerage (spot-rate pricing), last-mile delivery (route cost). Both are good, but more crowded and less distinctive. |
| P2 | **The KPI is margin leakage**: cost overrun above the estimator's planned cost, floored at zero per move | The pricing team controls it, finance can reconcile it, and it moves gross margin directly. Over-quotes are *not* netted against under-quotes, because an over-quote doesn't refund an under-quote (it usually loses the job instead). | Gross margin % alone (too many causes outside pricing), mean estimate error (not in dollars the CFO cares about). |
| P3 | **Target gross margin 23%** | It is what the rate card implies: a 30% markup on planned cost before discounts. It's the margin the business *thinks* it's quoting, so the gap to realized margin (13.7% in 2026) is the story. | A benchmark from industry reports. Rejected: not verifiable for a fictional company. |
| P4 | **Root causes planted in the synthetic data**: remote surveys underestimate weight (and their share grows), the rate card undercounts stairs and long carries, it assumes a stale diesel price, and estimators have personal biases | These are the causes movers actually cite for estimate overruns. Planting them means the model and Genie can be checked against known truth: the generator prints the ground truth, and the evidence shows the build recovering it. | Purely random noise (nothing to find), a public dataset (no public mover cost data exists at move level). |

## Data and pipeline

| # | Decision | Why | Alternatives |
|---|---|---|---|
| D1 | **Synthetic data generated in-platform**, seeded and deterministic, landed as JSON/CSV files per source system | No real customer data, as the FE Bar requires. Files in a volume are the most common real-world landing pattern, and a fixed seed makes every number reproducible. | Faker on Spark (unnecessary at 85k moves), a single pre-joined table (would skip the integration work the brief asks for). |
| D2 | **Lakeflow Declarative Pipeline in SQL**, Auto Loader → bronze streaming tables | SQL is readable by the widest audience. Auto Loader gives incremental, exactly-once ingestion, so a new daily extract is processed without reprocessing history (shown by the incremental run in the evidence). | Python pipeline (no Python-only feature needed), Lakeflow Connect (no SaaS source in this scenario). |
| D3 | **Data contracts as expectations**: DROP for unusable rows, FAIL for a missing key, WARN for soft checks | Each planted defect is caught and counted in the event log (`evidence/pipeline_run.md`). A missing `move_id` stops the pipeline because it means the CRM extract is broken. A missing weight only drops that row. | Quarantine tables (heavier, worth adding when ops needs to fix rows). |
| D4 | **AUTO CDC (SCD1) for bookings** | The CRM re-sends bookings, and 254 duplicates were planted. SCD1 keeps the latest version per `move_id`, declaratively. | `dropDuplicates` with watermarks (more code, same result), SCD2 (no requirement for booking history). |
| D5 | **Gold keeps every business dimension** (region, branch, segment, survey, move type) | Genie and analysts slice by these. Aggregating them away loses questions that can't be recovered later. | Pre-aggregated cubes only. |

## Governance

| # | Decision | Why | Alternatives |
|---|---|---|---|
| G1 | **PII masked at the table** with a UC column mask attached in the pipeline DDL | No unmasked copy ever exists downstream, and it applies to every tool (SQL, Genie, notebooks, the app) with no per-tool configuration. Only `northstar_pii_readers` (customer service) sees PII. | Dropping PII in silver (customer service still needs it), views with `CASE` (bypassable by querying the table). |
| G2 | **Region row filter driven by an access-map table** | Branch managers see their own region. A new manager is one `INSERT`, not a code change. HQ pricing and the app's service principal map to `*`. | Hard-coded group names in the function (needs a redeploy per org change), ABAC policies (a good next step once governed tags cover region). |
| G3 | **Governed tags** `data_classification` / `pii_type` plus plain discovery tags | The metastore enforces allowed values for governed tags, so classification can't drift. | Free-text tags only. |
| G4 | **The app's service principal is least-privilege**: SELECT on gold and intel only, nothing on bronze or silver | The app never needs row-level PII, so it can't leak what it can't read. | Granting the catalog (simpler, but over-privileged). |

## ML and GenAI

| # | Decision | Why | Alternatives |
|---|---|---|---|
| M1 | **Predict actual cost to serve** (regression), then derive the flag | One model gives a dollar figure the analyst can price from, *and* a risk flag. A classifier would only say "risky". | Under-quote classifier, a per-survey-type overrun factor (simpler, more explainable; a good fallback if the business wants rules). |
| M2 | **Quote-time features only**, including the estimator's own estimate | No leakage of post-move facts. Using the estimate as a feature means the model learns *corrections* to the rate card, which is what the business needs. | Training without the estimate (worse, and harder to explain). |
| M3 | **Time-based split**, test = Sep 2026 onward (includes the diesel spike) | It mirrors production: train on the past, predict the future, survive drift. | A random split (overstates accuracy). |
| M4 | **Baseline = the estimator; promotion gate** = at least 25% lower MAE *and* at least 50% of leakage on flagged quotes | The model must beat what the business does today, in the business's units, or it doesn't ship. | Accuracy-only gates. |
| M5 | **XGBoost** (it beat ridge regression on validation) | Strong on tabular data, fast, and provides exact per-feature contributions (SHAP) without extra libraries. | LightGBM (similar), deep learning (no benefit at this scale). |
| M6 | **Honest result: 29% lower error, not magic** | The remaining error is mostly survey noise that no model can see (furniture a phone survey missed). That argues for the second lever: re-survey high-risk phone quotes. | Tuning to a flashier number. |
| M7 | **Explanations = the model's own SHAP contributions, narrated by an LLM** (`ai_query`, Claude Haiku 5.5) | The LLM gets only the numbers and must not invent facts, so the note is grounded and auditable. Haiku is fast and cheap for batch work. Notes are generated only for at-risk quotes the LLM hasn't explained under the current model version. | A free-form LLM judgement (not grounded), no narrative (estimators won't read SHAP tables). |
| M8 | **Risk tiers**: high if predicted margin < 5%, medium if < 12% | High = probably loses money and needs review. Medium = well under target. This gives about 7 high-risk quotes a day (about 12 in the summer peak), a workload one or two pricing analysts can absorb. | A single threshold. |
| M9 | **Recommended price** = predicted cost / (1 − 23%), never below the current quote | It restores the target margin. The analyst decides. In the demo, one quote was repriced *below* the recommendation to protect the close rate. | Auto-repricing (removes the human from a customer-facing decision). |

## Serving and the app

| # | Decision | Why | Alternatives |
|---|---|---|---|
| S1 | **Lakebase for the review queue and decisions** | An interactive workflow needs millisecond reads and transactional writes with an audit trail. A SQL warehouse is the wrong tool for row-level writes. | Delta + warehouse for everything (no OLTP writes), an external Postgres (another system to govern). |
| S2 | **Synced table** (UC → Postgres, triggered) for the queue, maintained with **MERGE + Change Data Feed** | Only changed quotes flow to Postgres, and quotes already explained keep their note, so LLM cost isn't repeated. | Full snapshot each run. |
| S3 | **Lakehouse Sync** (Postgres → UC, CDC) for decisions | Analyst decisions become an SCD2 history table in Unity Catalog. Genie can answer "how much did repricing add?", and future training can learn from analyst overrides. That closes the loop. | A nightly export job (more code, staler). |
| S4 | **FastAPI and one static HTML page** | No frontend build step; everything is readable as text. | AppKit/React (richer, more moving parts), Streamlit (less control over the workflow UI). |
| S5 | **App KPIs and Genie use the same metric view** | A mismatch was found during the build (the app bucketed by week, Genie by completion date) and fixed by pointing both at the metric view. One definition per KPI. | Per-tool SQL. |

## Known limitations and next steps

* **Two annualized leakage figures.** The training notebook annualizes the Sep–Nov hold-out window and prints about $8.3M a year
  on flagged quotes. That window is peak season, during the diesel spike. The business case uses the more conservative
  full-year 2026 run rate: $11.3M of leakage × 56% on flagged quotes = $6.3M a year.

* **Synthetic data.** Ground truth is known, which is good for validation, but real survey error will be messier. The first real-data step is a backtest on a branch's last 12 months.
* **No lost-bid modeling.** Raising a price can lose the job. Next: add win/loss outcomes and optimize expected margin, not just margin.
* **The region filter uses a mapping table.** Next: move to ABAC policies on a governed `region` tag.
* **Retraining is manual (re-run the job).** Next: a schedule, plus a drift monitor on survey mix and diesel.
