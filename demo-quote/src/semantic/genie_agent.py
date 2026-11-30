"""Definition of the 'Northstar Pricing Analyst' Genie Agent, kept in code so it is reviewable and reproducible.

build_serialized_space(catalog) returns the serialized_space JSON for the Genie create/update API.
IDs are deterministic (derived from the content), so re-deploying produces a stable diff.
"""
import hashlib
import json

TITLE = "Northstar Pricing Analyst"
DESCRIPTION = (
    "Ask about quote accuracy, cost to serve, gross margin and margin leakage for Northstar Moving & Storage, "
    "and about open quotes the cost-to-serve model flagged as under-priced. Synthetic data."
)

SAMPLE_QUESTIONS = [
    "What was gross margin % and margin leakage by quarter?",
    "Which survey method causes the most margin leakage?",
    "Which 5 branches had the highest under-quote rate in 2026?",
    "How much margin is at risk in open quotes, by region?",
    "Has the under-quote rate for virtual surveys changed since 2024?",
]

TEXT_INSTRUCTIONS = [
    "Northstar Moving & Storage is a household-goods mover. Estimators write quotes from a survey (in_home, virtual_video or phone). "
    "Cost to serve is only known after the move. 'Under-quoted' means actual cost exceeded the estimator's planned cost by more than 10%.",
    "For any question about completed moves (revenue, cost, margin, margin %, leakage, under-quote rate, estimate accuracy), "
    "use the metric view quote_accuracy_metrics and MEASURE() on its measures. Do not recompute these KPIs from raw columns.",
    "Margin leakage = cost overrun above the estimator's planned cost, floored at zero per move. Company gross margin target is 23%.",
    "For open quotes (moves that have not happened yet) use quote_risk_scores: predicted_cost comes from the ML model, "
    "margin_at_risk is predicted cost above the estimate, risk_tier is high (predicted margin < 5%), medium (< 12%) or low.",
    "For decisions the pricing team made in the review app, use lb_quote_decisions_history (Lakehouse Sync CDC history of the "
    "app's pricing.quote_decisions table; use rows where _pg_change_type = 'insert'). The log is append-only and a quote can have "
    "several entries (for example a correction), so the CURRENT decision for a quote is its row with the highest decision_id. "
    "Count quotes and revenue from current decisions only, never from every row. action is reprice, keep_price or escalate; "
    "added revenue from a reprice = final_price - quoted_price.",
    "Present money as USD with no decimals and rates as percentages with one decimal. When asked about 'this year' use the "
    "latest year in the data. When the user says 'virtual' they mean survey_type = 'virtual_video'.",
]


def _id(*parts) -> str:
    return hashlib.md5("|".join(parts).encode()).hexdigest()


def build_serialized_space(catalog: str, include_decisions: bool = True) -> str:
    mv = f"{catalog}.intel.quote_accuracy_metrics"
    tables = [
        {"identifier": f"{catalog}.intel.quote_risk_scores",
         "column_configs": [
             {"column_name": "region", "enable_entity_matching": True, "enable_format_assistance": True},
             {"column_name": "risk_tier", "enable_entity_matching": True, "enable_format_assistance": True},
             {"column_name": "survey_type", "enable_entity_matching": True, "enable_format_assistance": True},
         ]},
        {"identifier": f"{catalog}.moves.gold_branch_weekly"},
    ]
    if include_decisions:
        tables.append({"identifier": f"{catalog}.intel.lb_quote_decisions_history"})
    example_sqls = [
        ("What was gross margin % and margin leakage by quarter?",
         f"SELECT `Completed Quarter`, MEASURE(`Revenue`) AS revenue, MEASURE(`Gross Margin Pct`) AS gross_margin_pct, "
         f"MEASURE(`Margin Leakage`) AS margin_leakage FROM {mv} GROUP BY ALL ORDER BY 1"),
        ("Which survey method causes the most margin leakage?",
         f"SELECT `Survey Method`, MEASURE(`Moves`) AS moves, MEASURE(`Under-Quote Rate`) AS under_quote_rate, "
         f"MEASURE(`Margin Leakage`) AS margin_leakage FROM {mv} GROUP BY ALL ORDER BY margin_leakage DESC"),
        ("How much margin is at risk in open quotes by region?",
         f"SELECT region, count(*) AS open_quotes, count_if(risk_tier IN ('high','medium')) AS at_risk_quotes, "
         f"round(sum(margin_at_risk)) AS margin_at_risk, round(sum(recommended_price - quoted_price)) AS repricing_uplift "
         f"FROM {catalog}.intel.quote_risk_scores GROUP BY region ORDER BY margin_at_risk DESC"),
    ]
    payload = {
        "version": 2,
        "config": {"sample_questions": sorted(
            [{"id": _id("sq", q), "question": [q]} for q in SAMPLE_QUESTIONS], key=lambda x: x["id"])},
        "data_sources": {
            "tables": sorted(tables, key=lambda t: t["identifier"]),
            "metric_views": [{"identifier": mv}],
        },
        "instructions": {
            "text_instructions": [{"id": _id("ti"), "content": [s + "\n" for s in TEXT_INSTRUCTIONS]}],
            "example_question_sqls": sorted(
                [{"id": _id("eq", q), "question": [q], "sql": [s]} for q, s in example_sqls], key=lambda x: x["id"]),
        },
    }
    for t in payload["data_sources"]["tables"]:
        if "column_configs" in t:
            t["column_configs"] = sorted(t["column_configs"], key=lambda c: c["column_name"])
    return json.dumps(payload)
