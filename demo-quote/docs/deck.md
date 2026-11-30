---
title: "Stop pricing moves we lose money on"
subtitle: "Northstar Moving & Storage · Quote Intelligence on Databricks"
---

# Stop pricing moves we lose money on

**Northstar Moving & Storage · Quote Intelligence**

Recover **$2–4M a year of margin leakage** by catching under-quoted moves *before* the truck rolls, using the data Northstar already has.

*For: CFO (executive sponsor) · VP Pricing & Estimating (domain owner)*

*All figures from a working build on synthetic Northstar data.*

---

# The problem: we quote a 23% margin and deliver 13.7%

| | 2024 | 2025 | 2026 YTD |
|---|---|---|---|
| Gross margin (plan 23%) | 15.6% | 15.3% | **13.7%** |
| Margin leakage: cost overruns above the estimate | $7.4M | $8.8M | **$10.0M** |
| Moves that ran >10% over estimate | 23% | 25% | **29%** |

* Every binding quote that runs over is margin we can't bill back.
* **It's getting worse every year**, and it will keep getting worse, because the cause is growing.

---

# Why: the way we survey changed, the rate card didn't

* **Remote surveys went from 43% to 66% of moves in two years.** Customers like them and they're cheaper to run.
* But they **miss weight**. A third of video-surveyed moves and **45% of phone-surveyed moves** run over.
  Phone-surveyed moves earn **9.6% gross margin** against a 23% plan.
* The rate card also **undercounts stairs and long carries** and assumes **a diesel price we haven't paid since summer**.

> **Margin leakage by survey method (all completed moves):** video $13.3M · in-home $7.1M · phone $5.9M

*Source: Genie Agent answering "Which survey method causes the most margin leakage?" over the governed metric view.*

---

# What changes: every quote gets a second opinion in dollars

**Before the move is confirmed:**

1. **Predicted cost to serve.** A model trained on 82,000 completed moves predicts what *this* move will really cost.
2. **Margin at risk.** If the quote won't hit target margin, it goes to the pricing team's queue, ranked by dollars at risk.
3. **Why, in plain English.** *"The model predicts $15,708 against your $12,278 estimate. Distance (+$1,564), surveyed weight
   (+$927) and the phone survey (+$897) account for the gap. Re-quote at $20,400."* (an actual note from the build)
4. **A human decides.** Reprice, keep, or escalate. One click, logged with who and why.

---

# Proof it works, on moves the model never saw

Tested on the most recent 3 months of completed moves (including the fall diesel spike):

| | Estimators today | With the model |
|---|---|---|
| Average cost-estimate error | $493 | **$348 (−29%)** |
| Under-quoted moves caught before the move | none | **6 in 10** |
| Share of margin leakage on flagged quotes | n/a | **56%** |

* Flag precision 63%: about two out of three flagged quotes really would have run over.
* The model is promoted only if it beats the estimators by a set margin. Every version is tracked and can be rolled back.

---

# The value: $2–4M a year, about 2 points of gross margin

Leakage is running at **$11.3M a year**. Quotes the model flags hold **$6.3M** of it.

| How much of the flagged leakage pricing recovers (reprice or re-survey) | 30% | **50%** | 70% |
|---|---|---|---|
| Margin recovered per year | $1.9M | **$3.2M** | $4.4M |
| Gross margin points (on ~$150M revenue) | +1.3 | **+2.1** | +2.9 |

**Effort:** about 7 high-risk quotes a day company-wide (about 12 in the summer peak), roughly 1–2 analyst-hours a day.
**Assumptions to validate in a pilot:** recovery rate, and how many customers walk when a quote rises. Measured, not assumed:
every decision is logged, so the pilot reports actual dollars recovered.

---

# What the pricing team sees

**Northstar Quote Review** (a Databricks App):

* **Overview:** margin and leakage by quarter, where leakage comes from, dollars recovered so far.
* **Review queue:** at-risk quotes ranked by dollars at risk. Each quote shows predicted cost, margin at the quoted price, the
  recommended price, the top cost drivers and the estimator note. *Reprice · Keep · Escalate.*
* **Ask Genie:** "Which branches under-quote the most?" · "How much has repricing added this month?" · plain-English answers on
  the same numbers finance uses.

Decisions feed straight back into reporting, so we can see what pricing recovered by branch, estimator and week.

---

# Built on one governed platform, not a new silo

* **Data:** the booking CRM, estimating tool, dispatch/payroll and fuel-card extracts, ingested daily and quality-checked
  automatically (1,000+ bad records caught and held back in the first load).
* **Trust:** customer names, emails and phones are masked for everyone except customer service. Regional managers see only their
  region. One definition of "gross margin" and "leakage" for the app, Genie and finance.
* **Operations:** one daily job, serverless, no servers to run. The review app and its database scale to zero overnight.

*For the technical team: Lakeflow pipelines · Unity Catalog · MLflow · Lakebase Postgres · Genie · Databricks Apps.*

---

# Plan: prove it in one region in 8 weeks

| Weeks | What happens | Outcome |
|---|---|---|
| 1–2 | Connect real extracts for one region; backtest on its last 12 months | Validated accuracy on *our* data |
| 3–6 | Pricing works the queue for new quotes in that region | Measured dollars recovered and the walk-away rate |
| 7–8 | Read-out: recovered margin vs. control branches | Go / no-go for all 24 branches |

**Decision today:** sponsor the pilot region and nominate one pricing analyst and one estimating lead.

---

# Appendix: definitions

* **Margin leakage:** actual cost above the estimator's planned cost, per move, never negative. It is what pricing controls.
* **Under-quoted:** actual cost more than 10% above the estimate.
* **High risk:** predicted margin at the quoted price below 5%. **Medium:** below 12%.
* **Recommended price:** predicted cost plus the 23% target margin; never below the current quote.
* **Data:** synthetic data modeled on a national mover (24 branches, 85k moves, Jan 2024–Nov 2026). No real customer data.
