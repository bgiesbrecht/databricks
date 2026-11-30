"""Deploy the semantic layer: the metric view and the Genie Agent. Then benchmark Genie and save transcripts.

Usage:
  python scripts/deploy_semantic_layer.py --profile <profile> [--catalog relocation_demo] [--benchmark]

The Genie space id is written to .state/genie_space_id (git-ignored), which the app deploy reads.
"""
import argparse
import json
import pathlib
import sys
import time

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import StatementState

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src" / "semantic"))
import genie_agent  # noqa: E402

BENCHMARK = [
    "What was gross margin % and margin leakage by quarter in 2026?",
    "Which survey method causes the most margin leakage, and what is its under-quote rate?",
    "Which 5 branches had the highest under-quote rate in 2026?",
    "How much margin is at risk in open quotes by region?",
    "Did gross margin % fall between 2024 and 2026?",
    "How many quotes has the pricing team repriced in the review app, and how much did that add to revenue?",
]


def run_sql(w, warehouse_id, statement):
    r = w.statement_execution.execute_statement(statement=statement, warehouse_id=warehouse_id, wait_timeout="50s")
    while r.status.state in (StatementState.PENDING, StatementState.RUNNING):
        time.sleep(2)
        r = w.statement_execution.get_statement(r.statement_id)
    if r.status.state != StatementState.SUCCEEDED:
        raise RuntimeError(r.status.error.message if r.status.error else r.status.state)
    return r


def warehouse(w, name="Serverless Starter Warehouse"):
    return next(x.id for x in w.warehouses.list() if x.name == name)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--profile", required=True)
    ap.add_argument("--catalog", default="relocation_demo")
    ap.add_argument("--benchmark", action="store_true")
    ap.add_argument("--no-decisions", action="store_true", help="omit quote_decisions_history (before Lakehouse Sync exists)")
    a = ap.parse_args()
    w = WorkspaceClient(profile=a.profile)
    wh = warehouse(w)

    ddl = (ROOT / "src/semantic/quote_accuracy_metrics.sql").read_text().replace("{{catalog}}", a.catalog)
    run_sql(w, wh, ddl)
    print(f"metric view {a.catalog}.intel.quote_accuracy_metrics created")

    state = ROOT / ".state"
    state.mkdir(exist_ok=True)
    sid_file = state / "genie_space_id"
    space = genie_agent.build_serialized_space(a.catalog, include_decisions=not a.no_decisions)
    if sid_file.exists():
        sid = sid_file.read_text().strip()
        w.genie.update_space(sid, serialized_space=space, title=genie_agent.TITLE, description=genie_agent.DESCRIPTION, warehouse_id=wh)
        print(f"updated Genie space {sid}")
    else:
        s = w.genie.create_space(warehouse_id=wh, serialized_space=space, title=genie_agent.TITLE, description=genie_agent.DESCRIPTION)
        sid = s.space_id
        sid_file.write_text(sid)
        print(f"created Genie space {sid}")

    if a.benchmark:
        out = ROOT / "evidence" / "genie_transcripts.md"
        out.parent.mkdir(exist_ok=True)
        lines = [f"# Genie Agent transcripts: {genie_agent.TITLE}", "",
                 "Each question was sent to the Genie Conversation API by `scripts/deploy_semantic_layer.py --benchmark`.",
                 "Below are Genie's text answer, the SQL it generated, and the first rows of the result, verbatim.", ""]
        for q in BENCHMARK:
            t0 = time.time()
            msg = w.genie.start_conversation_and_wait(sid, q)
            lines += [f"## Q: {q}", "", f"_status: {msg.status}, {time.time() - t0:.1f}s_", ""]
            for att in msg.attachments or []:
                if att.text and att.text.content:
                    lines += ["**Answer:** " + att.text.content.strip(), ""]
                if att.query:
                    lines += ["```sql", att.query.query.strip(), "```", ""]
                    res = w.genie.get_message_attachment_query_result(sid, msg.conversation_id, msg.id, att.attachment_id)
                    sr = res.statement_response
                    if sr and sr.manifest and sr.result:
                        cols = [c.name for c in sr.manifest.schema.columns]
                        lines += ["| " + " | ".join(cols) + " |", "|" + "---|" * len(cols)]
                        lines += ["| " + " | ".join("" if v is None else str(v) for v in row) + " |" for row in (sr.result.data_array or [])[:12]]
                        lines.append("")
            print(f"answered: {q}")
        out.write_text("\n".join(lines) + "\n")
        print(f"wrote {out.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
