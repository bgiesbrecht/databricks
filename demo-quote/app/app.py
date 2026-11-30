"""Northstar Quote Review: the pricing team's workbench.

Three data paths, each matched to its job:
  * Lakebase (Postgres)   - the review queue (synced from Unity Catalog) and analyst decisions (written here).
                             Millisecond reads and transactional writes for an interactive workflow.
  * SQL warehouse          - executive KPIs straight from the governed gold tables in Unity Catalog.
  * Genie Conversation API - natural-language questions over the same governed tables.

Runs as the app's service principal. The analyst's identity comes from the X-Forwarded-Email header and is
recorded on every decision.
"""
import json
import logging
import os
import threading
import time
from decimal import Decimal

import psycopg
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import StatementState
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from psycopg.rows import dict_row
from pydantic import BaseModel, Field

log = logging.getLogger("quote-review")
logging.basicConfig(level=logging.INFO)

w = WorkspaceClient()
CATALOG = os.environ.get("CATALOG", "relocation_demo")
WAREHOUSE_ID = os.environ.get("DATABRICKS_WAREHOUSE_ID")
GENIE_SPACE_ID = os.environ.get("GENIE_SPACE_ID")
QUEUE_TABLE = os.environ.get("QUEUE_TABLE", "intel_serving.quote_review_queue")  # Lakebase synced table

# ---------------------------------------------------------------------------------------------
# Lakebase connection with OAuth token refresh (tokens last 1 hour; refresh every 40 minutes)
# ---------------------------------------------------------------------------------------------
_token = {"value": None, "at": 0.0}
_lock = threading.Lock()


def _pg_token() -> str:
    with _lock:
        if not _token["value"] or time.time() - _token["at"] > 40 * 60:
            _token["value"] = w.postgres.generate_database_credential(endpoint=os.environ["LAKEBASE_ENDPOINT"]).token
            _token["at"] = time.time()
        return _token["value"]


def pg():
    return psycopg.connect(
        host=os.environ["PGHOST"], port=int(os.environ.get("PGPORT", "5432")), dbname=os.environ["PGDATABASE"],
        user=os.environ["PGUSER"], password=_pg_token(), sslmode="require", row_factory=dict_row, connect_timeout=10,
    )


DDL = """
CREATE SCHEMA IF NOT EXISTS pricing;
CREATE TABLE IF NOT EXISTS pricing.quote_decisions (
  decision_id    BIGSERIAL PRIMARY KEY,
  quote_id       TEXT NOT NULL,
  action         TEXT NOT NULL CHECK (action IN ('reprice', 'keep_price', 'escalate')),
  quoted_price   NUMERIC(12,2) NOT NULL,
  final_price    NUMERIC(12,2) NOT NULL,
  predicted_cost NUMERIC(12,2) NOT NULL,
  model_version  INT,
  analyst        TEXT NOT NULL,
  note           TEXT,
  decided_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS quote_decisions_quote_idx ON pricing.quote_decisions (quote_id, decided_at DESC);
-- Lakehouse Sync (Postgres -> Unity Catalog CDC) needs full row images for updates and deletes.
ALTER TABLE pricing.quote_decisions REPLICA IDENTITY FULL;
"""


def init_db():
    with pg() as conn:
        conn.execute(DDL)
    log.info("Lakebase schema ready")


# ---------------------------------------------------------------------------------------------
# SQL warehouse helper (governed gold tables in Unity Catalog)
# ---------------------------------------------------------------------------------------------
def sql_rows(statement: str):
    r = w.statement_execution.execute_statement(statement=statement, warehouse_id=WAREHOUSE_ID, wait_timeout="30s")
    while r.status.state in (StatementState.PENDING, StatementState.RUNNING):
        time.sleep(1)
        r = w.statement_execution.get_statement(r.statement_id)
    if r.status.state != StatementState.SUCCEEDED:
        raise HTTPException(502, f"warehouse query failed: {r.status.error.message if r.status.error else r.status.state}")
    cols = [c.name for c in r.manifest.schema.columns]
    return [dict(zip(cols, row)) for row in (r.result.data_array or [])]


def clean(rows):
    """Make Postgres/Decimal rows JSON friendly."""
    out = []
    for r in rows:
        out.append({k: (float(v) if isinstance(v, Decimal) else v.isoformat() if hasattr(v, "isoformat") else v) for k, v in r.items()})
    return out


app = FastAPI(title="Northstar Quote Review")


@app.on_event("startup")
def startup():
    try:
        init_db()
    except Exception as e:  # keep the app up so /api/health can report the problem
        log.exception("Lakebase init failed: %s", e)


@app.get("/api/health")
def health():
    status = {"app": "ok"}
    try:
        t0 = time.perf_counter()
        with pg() as conn:
            status["queue_rows"] = conn.execute(f"SELECT count(*) AS n FROM {QUEUE_TABLE}").fetchone()["n"]
        status["lakebase_ms"] = round((time.perf_counter() - t0) * 1000, 1)
    except Exception as e:
        status["lakebase_error"] = str(e)[:300]
    return status


@app.get("/api/kpis")
def kpis():
    """Executive view from the governed gold layer: last 4 quarters plus the open pipeline at risk."""
    mv = f"{CATALOG}.intel.quote_accuracy_metrics"  # the governed metric view: same definitions Genie uses
    quarters = sql_rows(f"""
        SELECT `Completed Quarter` AS quarter, MEASURE(`Moves`) AS moves, round(MEASURE(`Revenue`)) AS revenue,
               round(MEASURE(`Gross Margin`)) AS gross_margin, round(MEASURE(`Gross Margin Pct`), 4) AS gross_margin_pct,
               round(MEASURE(`Margin Leakage`)) AS margin_leakage, round(MEASURE(`Under-Quote Rate`), 4) AS under_quoted_rate
        FROM {mv} GROUP BY ALL ORDER BY quarter DESC LIMIT 4""")
    by_survey = sql_rows(f"""
        SELECT `Survey Method` AS survey_type, MEASURE(`Moves`) AS moves, round(MEASURE(`Under-Quote Rate`), 4) AS under_quoted_rate,
               round(MEASURE(`Margin Leakage`)) AS margin_leakage
        FROM {mv} WHERE `Completed Month` >= add_months(date_trunc('MONTH', current_date()), -12)
        GROUP BY ALL ORDER BY margin_leakage DESC""")
    with pg() as conn:
        pipeline = conn.execute(f"""
            SELECT risk_tier, count(*) AS quotes, round(sum(quoted_price)) AS quoted_revenue,
                   round(sum(margin_at_risk)) AS margin_at_risk, round(sum(recommended_price - quoted_price)) AS uplift
            FROM {QUEUE_TABLE} GROUP BY risk_tier""").fetchall()
        decided = conn.execute("""
            SELECT count(DISTINCT quote_id) AS quotes_decided,
                   coalesce(round(sum(final_price - quoted_price) FILTER (WHERE action = 'reprice')), 0) AS margin_recovered
            FROM (SELECT DISTINCT ON (quote_id) * FROM pricing.quote_decisions ORDER BY quote_id, decided_at DESC) d""").fetchone()
    return {"quarters": quarters, "by_survey": by_survey, "open_pipeline": clean(pipeline), "decisions": clean([decided])[0]}


@app.get("/api/queue")
def queue(tier: str | None = None, region: str | None = None, status: str = "pending", limit: int = 100):
    where, params = ["1=1"], []
    if tier:
        where.append("q.risk_tier = %s"); params.append(tier)
    if region:
        where.append("q.region = %s"); params.append(region)
    if status == "pending":
        where.append("d.quote_id IS NULL")
    elif status == "decided":
        where.append("d.quote_id IS NOT NULL")
    t0 = time.perf_counter()
    with pg() as conn:
        rows = conn.execute(f"""
            SELECT q.quote_id, q.branch_name, q.region, q.move_type, q.survey_type, q.requested_move_date,
                   q.quoted_price, q.estimator_cost_estimate, q.predicted_cost, q.predicted_margin_pct, q.recommended_price,
                   q.margin_at_risk, q.risk_tier, d.action AS decision, d.final_price, d.analyst, d.decided_at
            FROM {QUEUE_TABLE} q
            LEFT JOIN (SELECT DISTINCT ON (quote_id) * FROM pricing.quote_decisions ORDER BY quote_id, decided_at DESC) d
              ON d.quote_id = q.quote_id
            WHERE {' AND '.join(where)}
            ORDER BY q.margin_at_risk DESC LIMIT %s""", params + [limit]).fetchall()
    return {"rows": clean(rows), "lakebase_ms": round((time.perf_counter() - t0) * 1000, 1)}


@app.get("/api/quote/{quote_id}")
def quote(quote_id: str):
    with pg() as conn:
        q = conn.execute(f"SELECT * FROM {QUEUE_TABLE} WHERE quote_id = %s", [quote_id]).fetchone()
        if not q:
            raise HTTPException(404, "quote not in review queue")
        history = conn.execute("SELECT * FROM pricing.quote_decisions WHERE quote_id = %s ORDER BY decided_at DESC", [quote_id]).fetchall()
    q = clean([q])[0]
    q["top_drivers"] = json.loads(q["top_drivers"]) if q.get("top_drivers") else []
    return {"quote": q, "history": clean(history)}


class Decision(BaseModel):
    action: str = Field(pattern="^(reprice|keep_price|escalate)$")
    final_price: float | None = None
    note: str | None = Field(default=None, max_length=1000)


@app.post("/api/quote/{quote_id}/decision")
def decide(quote_id: str, d: Decision, request: Request):
    analyst = request.headers.get("X-Forwarded-Email") or request.headers.get("X-Forwarded-Preferred-Username") or "local-dev"
    with pg() as conn:
        q = conn.execute(f"SELECT quoted_price, predicted_cost, recommended_price, model_version FROM {QUEUE_TABLE} WHERE quote_id = %s", [quote_id]).fetchone()
        if not q:
            raise HTTPException(404, "quote not in review queue")
        final = d.final_price if d.action == "reprice" and d.final_price else (q["recommended_price"] if d.action == "reprice" else q["quoted_price"])
        row = conn.execute("""
            INSERT INTO pricing.quote_decisions (quote_id, action, quoted_price, final_price, predicted_cost, model_version, analyst, note)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s) RETURNING *""",
            [quote_id, d.action, q["quoted_price"], final, q["predicted_cost"], q["model_version"], analyst, d.note]).fetchone()
    log.info("decision %s on %s by %s", d.action, quote_id, analyst)
    return clean([row])[0]


class Ask(BaseModel):
    question: str = Field(min_length=3, max_length=500)
    conversation_id: str | None = None


@app.post("/api/genie")
def genie(a: Ask):
    if not GENIE_SPACE_ID:
        raise HTTPException(503, "Genie space not configured")
    if a.conversation_id:
        msg = w.genie.create_message_and_wait(GENIE_SPACE_ID, a.conversation_id, a.question)
    else:
        msg = w.genie.start_conversation_and_wait(GENIE_SPACE_ID, a.question)
    out = {"conversation_id": msg.conversation_id, "status": str(msg.status), "text": None, "sql": None, "columns": [], "rows": []}
    for att in msg.attachments or []:
        if att.text:
            out["text"] = att.text.content
        if att.query:
            out["sql"] = att.query.query
            out["description"] = att.query.description
            res = w.genie.get_message_attachment_query_result(GENIE_SPACE_ID, msg.conversation_id, msg.id, att.attachment_id)
            sr = res.statement_response
            if sr and sr.manifest:
                out["columns"] = [c.name for c in sr.manifest.schema.columns]
                out["rows"] = (sr.result.data_array or [])[:50] if sr.result else []
    return out


app.mount("/static", StaticFiles(directory="static"), name="static")


@app.get("/")
def index():
    return FileResponse("static/index.html")
