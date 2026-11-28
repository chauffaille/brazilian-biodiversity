"""Run dbt (Silver -> Gold) and record the run in metadata.transformation_runs.

    python /opt/airflow/dbt/scripts/run_dbt.py [--steps deps,seed,snapshot,run,test]
                                               [--full-refresh] [--airflow-run-id ...]

Each step is a separate dbt invocation. Their run_results.json files are aggregated into one
metadata row (models ok/error, tests pass/warn/fail, snapshots, rows affected). The script
exits non-zero if any step fails, so Airflow marks the task failed and retries.
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
import uuid
from collections import Counter
from pathlib import Path

DBT = os.environ.get("DBT_BIN", "dbt")
PROJECT = Path(os.environ.get("DBT_PROJECT_DIR", "/opt/airflow/dbt"))
PROFILES = os.environ.get("DBT_PROFILES_DIR", str(PROJECT))


def pg():
    import psycopg2

    c = psycopg2.connect(host=os.environ.get("BBI_PG_HOST", "postgres"),
                         port=int(os.environ.get("BBI_PG_PORT", "5432")),
                         dbname=os.environ.get("BBI_PG_DB", "biodiversity_dw"),
                         user=os.environ.get("BBI_PG_USER", "etl_user"),
                         password=os.environ.get("BBI_PG_PASSWORD", ""),
                         application_name="bbi_silver_to_gold")
    c.autocommit = True
    return c


def run_step(step: str, full_refresh: bool) -> tuple[int, list[dict]]:
    cmd = [DBT, step, "--project-dir", str(PROJECT), "--profiles-dir", PROFILES]
    if full_refresh and step in ("run", "build", "seed"):
        cmd.append("--full-refresh")
    if step == "source":
        cmd = [DBT, "source", "freshness", "--project-dir", str(PROJECT), "--profiles-dir", PROFILES]
    print("+", " ".join(cmd), flush=True)
    rc = subprocess.call(cmd, cwd=PROJECT)
    results = []
    rr = PROJECT / "target" / ("sources.json" if step == "source" else "run_results.json")
    if step != "deps" and rr.exists():
        results = json.loads(rr.read_text(encoding="utf-8")).get("results", [])
    return rc, results


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--steps", default="deps,seed,snapshot,run,test,source")
    ap.add_argument("--full-refresh", action="store_true")
    ap.add_argument("--airflow-dag-id")
    ap.add_argument("--airflow-run-id")
    a = ap.parse_args(argv)
    run_id, t0 = str(uuid.uuid4()), time.time()
    conn = pg()
    with conn.cursor() as cur:
        cur.execute("""insert into metadata.transformation_runs
                       (run_id, airflow_dag_id, airflow_run_id, dbt_command)
                       values (%s, %s, %s, %s)""",
                    (run_id, a.airflow_dag_id, a.airflow_run_id,
                     f"steps={a.steps} full_refresh={a.full_refresh}"))
    stats: Counter = Counter()
    failed: list[str] = []
    for step in a.steps.split(","):
        rc, results = run_step(step, a.full_refresh)
        for r in results:
            uid, status = r.get("unique_id", ""), r.get("status")
            kind = uid.split(".")[0]
            if kind == "model":
                stats["models_ok" if status == "success" else "models_error"] += 1
                stats["rows"] += (r.get("adapter_response") or {}).get("rows_affected") or 0
            elif kind == "snapshot":
                stats["snapshots_ok" if status == "success" else "models_error"] += 1
            elif kind == "test":
                stats[{"pass": "tests_pass", "warn": "tests_warn"}.get(status, "tests_fail")] += 1
            elif kind == "seed" and status != "success":
                stats["models_error"] += 1
        # `dbt source freshness` exits 1 on warn-level staleness too; only error fails the run
        if step == "source":
            if any(r.get("status") in ("error", "runtime error") for r in results):
                failed.append(step)
        elif rc != 0:
            failed.append(step)
            break
    status = "failed" if failed else "success"
    with conn.cursor() as cur:
        cur.execute("""update metadata.transformation_runs set status=%s, finished_at=now(),
                       models_ok=%s, models_error=%s, tests_pass=%s, tests_warn=%s, tests_fail=%s,
                       snapshots_ok=%s, rows_affected=%s, elapsed_s=%s, error_message=%s
                       where run_id=%s""",
                    (status, stats["models_ok"], stats["models_error"], stats["tests_pass"],
                     stats["tests_warn"], stats["tests_fail"], stats["snapshots_ok"], stats["rows"],
                     round(time.time() - t0, 1),
                     f"failed steps: {failed}" if failed else None, run_id))
    conn.close()
    print("SILVER_TO_GOLD_SUMMARY " + json.dumps({"run_id": run_id, "status": status,
                                                    "elapsed_s": round(time.time() - t0, 1),
                                                    **stats}))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
