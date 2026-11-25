"""Run SQL against Lakebase Postgres as the current user (OAuth token), printing results.

Usage: python scripts/pg.py --profile <profile> --endpoint projects/<p>/branches/<b>/endpoints/<e> "<sql>" ["<sql>" ...]
"""
import argparse
import time

import psycopg
from databricks.sdk import WorkspaceClient

ap = argparse.ArgumentParser()
ap.add_argument("--profile", required=True)
ap.add_argument("--endpoint", required=True)
ap.add_argument("--md", action="store_true")
ap.add_argument("sql", nargs="+")
a = ap.parse_args()

w = WorkspaceClient(profile=a.profile)
host = w.postgres.get_endpoint(name=a.endpoint).status.hosts.host
token = w.postgres.generate_database_credential(endpoint=a.endpoint).token
with psycopg.connect(host=host, dbname="databricks_postgres", user=w.current_user.me().user_name,
                     password=token, sslmode="require", autocommit=True) as conn:
    for s in a.sql:
        t0 = time.perf_counter()
        cur = conn.execute(s)
        ms = (time.perf_counter() - t0) * 1000
        if cur.description:
            cols = [d.name for d in cur.description]
            rows = cur.fetchall()
            if a.md:
                print("| " + " | ".join(cols) + " |\n|" + "---|" * len(cols))
                for r in rows:
                    print("| " + " | ".join("" if v is None else str(v) for v in r) + " |")
                print(f"\n_{len(rows)} rows in {ms:.1f} ms_\n")
            else:
                for r in rows:
                    print(dict(zip(cols, r)))
        else:
            print(f"ok ({ms:.1f} ms): {s[:90]}")
