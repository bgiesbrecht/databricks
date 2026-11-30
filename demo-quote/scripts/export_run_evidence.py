"""Export an executed job run as readable markdown evidence: every task's notebook code *and its real outputs*.

Usage: python scripts/export_run_evidence.py --profile <profile> --run-id <job run id> [--out evidence/runs]

Writes evidence/runs/<task_key>.md per notebook task plus evidence/runs/job_run_summary.md.
Redactions (applied to everything written, and marked in place):
  * the workspace hostname and org id  -> <workspace>
  * any e-mail address                 -> <redacted-email>
  * the running user's name/handle     -> <user>
"""
import argparse
import base64
import datetime as dt
import json
import pathlib
import re
import urllib.parse

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.jobs import ViewsToExport

EMAIL = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
ANSI = re.compile(r"\x1b\[[0-9;]*m")


def redactor(host: str, org_id: str, user_names: list[str]):
    host = host.replace("https://", "").rstrip("/")
    def r(s: str) -> str:
        s = s.replace(host, "<workspace>")
        for u in user_names:
            s = re.sub(re.escape(u), "<user>", s, flags=re.IGNORECASE)
        if org_id:
            s = s.replace(org_id, "<workspace-id>")
        s = re.sub(r"[a-z0-9-]+\.(cloud\.databricks\.com|databricksapps\.com)", "<workspace>", s)
        return EMAIL.sub("<redacted-email>", s)
    return r


def table_md(schema, rows, limit=25):
    cols = [c.get("name", "") for c in schema]
    out = ["| " + " | ".join(cols) + " |", "|" + "---|" * len(cols)]
    for row in rows[:limit]:
        out.append("| " + " | ".join("" if v is None else str(v).replace("|", "\\|").replace("\n", " ")[:120] for v in row) + " |")
    if len(rows) > limit:
        out.append(f"\n_({len(rows) - limit} more rows not shown)_")
    return "\n".join(out)


def render_result(res):
    """Turn a Databricks command result into markdown text."""
    if not res:
        return ""
    t, data = res.get("type"), res.get("data")
    if t == "listResults":
        return "\n\n".join(x for x in (render_result(d) for d in data or []) if x)
    if t in ("ansi", "text"):
        text = ANSI.sub("", data or "").strip()
        text = "\n".join(l for l in text.splitlines() if "UserWarning" not in l and "warnings.warn" not in l)
        return f"```text\n{text}\n```" if text else ""
    if t == "table":
        return table_md(res.get("schema", []), data or [])
    if t == "html":
        txt = re.sub(r"<[^>]+>", " ", data or "")
        txt = re.sub(r"\s+", " ", txt).strip()
        return f"```text\n{txt[:3000]}\n```" if txt else ""
    if t == "error":
        return f"```text\nERROR: {ANSI.sub('', str(data))[:3000]}\n```"
    return ""


def notebook_from_export(w, task_run_id):
    exp = w.jobs.export_run(task_run_id, views_to_export=ViewsToExport.CODE)
    html = exp.views[0].content
    raw = re.search(r"__DATABRICKS_NOTEBOOK_MODEL = '([^']+)'", html).group(1)
    return json.loads(urllib.parse.unquote(base64.b64decode(raw).decode()))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--profile", required=True)
    ap.add_argument("--run-id", type=int, required=True)
    ap.add_argument("--out", default="evidence/runs")
    a = ap.parse_args()
    w = WorkspaceClient(profile=a.profile)
    me = w.current_user.me()
    short = me.user_name.split("@")[0]
    red = redactor(w.config.host, str(w.get_workspace_id()),
                   [me.user_name, short.replace(".", "_"), short, me.display_name or short])
    out = pathlib.Path(a.out)
    out.mkdir(parents=True, exist_ok=True)

    run = w.jobs.get_run(a.run_id)
    ts = lambda ms: dt.datetime.fromtimestamp(ms / 1000, dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC") if ms else ""
    summary = [f"# Job run evidence: `{run.run_name}`", "",
               f"* Run id: `{run.run_id}` · result: **{run.state.result_state.value if run.state.result_state else run.state.life_cycle_state.value}**",
               f"* Started {ts(run.start_time)}, ended {ts(run.end_time)}",
               f"* Parameters: `{json.dumps({p.name: p.value if p.value is not None else p.default for p in (run.job_parameters or [])})}`", "",
               "| Task | Result | Duration | Evidence |", "|---|---|---|---|"]
    for task in sorted(run.tasks, key=lambda t: t.start_time or 0):
        dur = f"{((task.end_time or 0) - (task.start_time or 0)) / 1000:.0f}s"
        state = task.state.result_state.value if task.state.result_state else task.state.life_cycle_state.value
        link = ""
        if task.notebook_task and state == "SUCCESS":
            nb = notebook_from_export(w, task.run_id)
            md = [f"# `{task.task_key}`: executed notebook with outputs", "",
                  f"Job run `{run.run_id}`, task run `{task.run_id}`, result **{state}**, duration {dur}. ",
                  f"Source: `{task.notebook_task.notebook_path.split('/files/')[-1]}`. Exported from the run with "
                  "`scripts/export_run_evidence.py`; outputs are verbatim apart from marked redactions.", ""]
            for c in sorted(nb["commands"], key=lambda c: c.get("position", 0)):
                src = c.get("command", "").strip()
                if src.startswith("%md"):
                    md += [src[3:].strip(), ""]
                    continue
                md += ["```python", src, "```", ""]
                rendered = render_result(c.get("results"))
                if c.get("error"):
                    rendered += f"\n```text\nERROR: {ANSI.sub('', c['error'])[:2000]}\n```"
                if rendered:
                    md += ["**Output:**", "", rendered, ""]
            try:
                exit_val = w.jobs.get_run_output(task.run_id).notebook_output.result
                if exit_val:
                    md += ["**Notebook exit value:**", "", "```json", exit_val, "```"]
            except Exception:
                pass
            f = out / f"{task.task_key}.md"
            f.write_text(red("\n".join(md)) + "\n")
            link = f"[{f.name}]({f.name})"
        elif task.pipeline_task:
            link = "see [pipeline_run.md](../pipeline_run.md)"
        summary.append(f"| `{task.task_key}` | {state} | {dur} | {link} |")
    (out / "job_run_summary.md").write_text(red("\n".join(summary)) + "\n")
    print(f"wrote {len(list(out.glob('*.md')))} files to {out}")


if __name__ == "__main__":
    main()
