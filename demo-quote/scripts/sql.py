"""Run one SQL statement on the Serverless Starter Warehouse and print rows as JSON lines.

Usage: python scripts/sql.py --profile <profile> "<statement>" [--md]
"""
import argparse
import json
import time

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import StatementState


def run(w, statement, warehouse="Serverless Starter Warehouse"):
    wh = next(x.id for x in w.warehouses.list() if x.name == warehouse)
    r = w.statement_execution.execute_statement(statement=statement, warehouse_id=wh, wait_timeout="50s")
    while r.status.state in (StatementState.PENDING, StatementState.RUNNING):
        time.sleep(2)
        r = w.statement_execution.get_statement(r.statement_id)
    if r.status.state != StatementState.SUCCEEDED:
        raise SystemExit(f"SQL failed: {r.status.error.message if r.status.error else r.status.state}")
    cols = [c.name for c in r.manifest.schema.columns] if r.manifest and r.manifest.schema and r.manifest.schema.columns else []
    rows = (r.result.data_array or []) if r.result else []
    return cols, rows


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--profile", required=True)
    ap.add_argument("--md", action="store_true", help="print a markdown table")
    ap.add_argument("statement")
    a = ap.parse_args()
    cols, rows = run(WorkspaceClient(profile=a.profile), a.statement)
    if a.md:
        print("| " + " | ".join(cols) + " |\n|" + "---|" * len(cols))
        for r in rows:
            print("| " + " | ".join("" if v is None else str(v) for v in r) + " |")
    else:
        for r in rows:
            print(json.dumps(dict(zip(cols, r))))
