# Demo talk track: Northstar Quote Intelligence (20–25 min)

**In the room:** the CFO (executive sponsor, funds the decision) and the Director of Data & Analytics (architect, has to live with it).
**Structure:** frame → tell → show → tell, three times → value → ask. Lead with outcomes; go technical only when asked, then come back up.

---

## 0. Set up the demo (2 min, no screen yet)

> "Thanks for the time. Here's what I heard from your team: Northstar quotes moves at a 23% margin plan and has delivered
> under 14% this year, and the gap is widening. Margin leakage, meaning cost overruns above the estimate, is about $10M so far this year.
>
> In the next 20 minutes I'll show three things: **where that leakage comes from**, **how we catch it before the move happens**,
> and **what your pricing team does about it**. Then the business case and a pilot plan. Stop me anywhere."

*Check:* "Is margin leakage the number you track, or do you look at it differently?" (It gets them talking and anchors their KPI.)

## 1. Where the leakage comes from (tell → show → tell, 4 min)

**Tell:** "First, why it's happening. The answer surprised us."
**Show:** App → **Overview**. Quarterly margin falling 15.0% → 12.1% through 2026. *Where leakage comes from:* video surveys are the
biggest dollar bucket, and phone surveys run over almost half the time.
Then **Ask Genie**: *"Did gross margin % fall between 2024 and 2026?"* → "Yes, 15.6% → 13.7%." Open *Show the SQL* for the architect.
**Tell:** "Remote surveys went from 43% to 66% of your moves in two years. They're cheaper and customers like them, so you're not
going back. But the rate card still prices them as if someone walked through the house."

## 2. Catching it before the truck rolls (tell → show → tell, 6 min)

**Tell:** "So, instead of finding out after the move, we give every quote a second opinion in dollars, before it's confirmed."
**Show:** **Review queue** → filter *high* → open the top quote (a phone-surveyed interstate move).
* Estimator planned about $9.9k of cost and quoted $11.8k. The model predicts **$14.4k**, so the job loses money at this price.
* *What the rate card missed:* distance, home size and survey method, each in dollars.
* The **note for the estimator**, three sentences that are actionable and grounded only in those numbers.

**Tell:** "On the last three months of moves, which the model never saw, it cut estimating error by 29% and flagged the quotes that
held 56% of the leakage. It's not magic: some error is furniture a phone survey can't see. That's why the action for high-risk
phone quotes is often *re-survey*, not just *reprice*."

## 3. The pricing team acts (tell → show → tell, 4 min)

**Tell:** "A human stays in charge of the price the customer sees."
**Show:** Reprice the quote at a number **below** the recommendation ("protecting close rate"), add a note, and click Reprice.
The decision appears in history instantly. Back on Overview, *Recovered by repricing* updates.
Ask Genie: *"How much did repricing add to revenue?"* → it answers from the decision log.
**Tell:** "Every decision is logged: who, what, why. In a pilot we won't estimate the value, we'll count it."

## 4. Value and the ask (3 min, deck slides 6 and 9)

> "Leakage runs about $11M a year, and the flagged quotes hold about $6M of it. If pricing recovers half of that, it's **$3.2M a
> year, about 2 points of gross margin**. The effort is about 7 high-risk quotes a day.
> What I'd propose: one region, eight weeks, real extracts, measured against control branches. The decision I need is a pilot
> region and one pricing analyst."

---

## Questions to expect

### From the CFO (business altitude: cost, risk, time to value)

| They ask | Answer (lead with the outcome, then one supporting fact) |
|---|---|
| **"What does this cost?"** | "Small compared with the leakage. It runs serverless once a day, and the app and its database scale to zero overnight, so you pay for minutes of compute, not servers. Against $2–4M recovered, the platform cost is a rounding error. In the pilot we'll show the actual bill next to the dollars recovered." |
| **"If we raise prices, don't we lose jobs?"** | "Some, yes, and that's the right question. That's why the analyst decides and can price below the recommendation, and why the pilot measures the walk-away rate against control branches. Also, many of these jobs lose money at today's price, so losing a −7% margin move isn't a loss." |
| **"How fast do we see value?"** | "Weeks, not quarters. The pipeline, model and app already exist. A pilot is connecting your real extracts (weeks 1–2), then working the queue (weeks 3–6). The decision log reports recovered dollars from day one." |
| **"Why not just fix the rate card?"** | "Do both. The model tells you *which* corrections matter: survey method, stairs, diesel. But a rate card is one number per factor, and the model adjusts per move and per estimator. Use the findings to fix the card, and the queue to catch what the card still misses." |
| **"What's the risk if the model is wrong?"** | "It can only recommend; a person prices. It only ships if it beats your estimators on recent moves, every version is tracked and can be rolled back, and if it drifts, for example a fuel spike, we retrain on the same job." |
| **"Will estimators push back?"** | "The note is written to help them, not grade them: three sentences, in dollars, with the reason. And the data shows the problem is mostly the survey method and the rate card, not people." |

### From the architect (technical altitude: architecture, data quality, security, integration)

| They ask | Answer (real detail, then one sentence back up to the business) |
|---|---|
| **"Walk me through the architecture."** | "Extracts land in a Unity Catalog volume. A Lakeflow Declarative Pipeline in SQL runs Auto Loader into bronze, then silver with expectations and AUTO CDC to collapse CRM re-sends, then gold materialized views. The XGBoost model is tracked in MLflow and registered in UC with a `@champion` alias behind a gate. Scoring writes a queue table with `MERGE` and Change Data Feed, a synced table pushes changes to Lakebase Postgres, and the app reads and writes there. Decisions come back to UC through Lakehouse Sync CDC. Genie and the app share one metric view. One governed platform end to end." |
| **"How do you handle data quality?"** | "Declarative expectations per rule, with metrics in the event log. In the first load: 422 bookings without a surveyed weight, 169 zero-priced draft quotes, 163 unposted payroll rows, and so on, all dropped and counted. A missing move ID fails the pipeline, because that means the extract is broken. 254 duplicate sends were collapsed by AUTO CDC." |
| **"Where's the PII and who can see it?"** | "Customer name, email and phone exist only in bronze and silver. A UC column mask is attached in the pipeline DDL, so there's never an unmasked copy, and only the customer-service group sees clear values. The app's service principal can't read silver at all: it has SELECT on gold and intel only. Gold has a region row filter driven by an access table, so a new manager is one insert. Classification uses your governed tags." |
| **"Why Lakebase and not just the warehouse?"** | "Different jobs. The warehouse serves analytics; the review queue needs millisecond reads and transactional writes with an audit trail. Postgres in the same governance boundary does that: about 50 ms per call from the app. The sync is incremental via Change Data Feed, and decisions come back to Delta as SCD2 history, so it's not an island." |
| **"How does it integrate with our CRM and estimating tool?"** | "Today the pipeline reads file extracts, which is the lowest-friction start. Production options: Lakeflow Connect for supported sources, or the estimating tool calls the model directly. The queue is already in Postgres, so a write-back to the CRM is a small service on the decisions table." |
| **"How do you avoid leakage in the model and drift?"** | "Only quote-time features, and a time-based split where the test window is the most recent moves, including the diesel spike. The gate compares against your estimators in dollars. For drift: the job retrains on a schedule, and survey mix and diesel are the two features to monitor." |
| **"Can we see and change how Genie answers?"** | "Yes. The agent is defined as code: tables, instructions and example SQL. It uses the metric view, so 'gross margin %' means one thing. Every answer shows the SQL it ran, and the benchmark questions are versioned with it." |

### Switching altitude mid-answer

When the architect goes deep, finish with a sentence for the CFO: *"…which means the number finance sees and the number Genie
says are the same number."* When the CFO asks something technical, give the outcome first and offer the detail: *"Yes, it's
secure: customer data is masked for everyone but customer service. [Architect], happy to show you how it's enforced."*

## Demo safety

* Warm the app and the warehouse 5 minutes before (open Overview once).
* Have two Genie questions pre-asked in another tab in case Genie is slow.
* If something fails live: "This is a live system on synthetic data. Let me show you the same thing from this morning's run," and go to `evidence/`.
