"""
Phase 2 smoke test: verifies every service of the local stack from the host.

    python scripts/smoke_test.py

Needs only Python 3 + the docker CLI. Exit code 0 = all checks passed.
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def load_env() -> dict:
    env = {}
    for line in (ROOT / ".env").read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            env[k.strip()] = v.strip()
    return env


ENV = load_env()
RESULTS: list[tuple[str, bool, str]] = []


def compose(*args: str, timeout: int = 300) -> subprocess.CompletedProcess:
    return subprocess.run(["docker", "compose", *args], cwd=ROOT, capture_output=True,
                          text=True, timeout=timeout, encoding="utf-8", errors="replace")


def check(name: str, ok: bool, detail: str = "") -> bool:
    RESULTS.append((name, ok, detail))
    print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f" -> {detail}" if detail else ""))
    return ok


def http_json(url: str, timeout: int = 10):
    with urllib.request.urlopen(url, timeout=timeout) as r:
        return r.status, json.loads(r.read().decode() or "null")


def psql(sql: str, user: str, password: str, db: str) -> subprocess.CompletedProcess:
    return compose("exec", "-T", "-e", f"PGPASSWORD={password}", "postgres",
                   "psql", "-h", "localhost", "-U", user, "-d", db, "-tAX",
                   "-v", "ON_ERROR_STOP=1", "-c", sql)


def section_containers() -> None:
    r = compose("ps", "--all", "--format", "json")
    rows = [json.loads(l) for l in r.stdout.splitlines() if l.strip()]
    if r.stdout.strip().startswith("["):
        rows = json.loads(r.stdout)
    long_running = {"postgres", "minio", "airflow-apiserver", "airflow-scheduler",
                    "airflow-dag-processor", "spark-master", "spark-worker"}
    one_shot = {"minio-init", "airflow-init"}
    by_service = {row["Service"]: row for row in rows}
    for svc in sorted(long_running):
        row = by_service.get(svc)
        check(f"container {svc} healthy", bool(row) and row.get("Health") == "healthy",
              f"{row.get('State')}/{row.get('Health')}" if row else "missing")
    for svc in sorted(one_shot):
        row = by_service.get(svc)
        check(f"one-shot {svc} exited 0", bool(row) and row.get("ExitCode") == 0
              and row.get("State") == "exited",
              f"{row.get('State')} exit={row.get('ExitCode')}" if row else "missing")


def section_postgres() -> None:
    su, su_pw = ENV["POSTGRES_SUPERUSER"], ENV["POSTGRES_SUPERUSER_PASSWORD"]
    dw = ENV["POSTGRES_DW_DB"]
    r = psql("select string_agg(datname, ',' order by datname) from pg_database "
             "where not datistemplate", su, su_pw, "postgres")
    dbs = set(r.stdout.strip().split(","))
    check("postgres databases airflow + biodiversity_dw",
          {ENV["POSTGRES_AIRFLOW_DB"], dw} <= dbs, r.stdout.strip() or r.stderr.strip())
    r = psql("select string_agg(schema_name, ',' order by schema_name) from "
             "information_schema.schemata where schema_name in "
             "('metadata','staging','silver','gold')", su, su_pw, dw)
    check("postgres DW schemas", r.stdout.strip() == "gold,metadata,silver,staging",
          r.stdout.strip() or r.stderr.strip())
    expected = {"pipeline_runs", "ingestion_files", "ingestion_watermarks", "reference_ids",
                "api_requests", "data_quality_results", "processing_runs",
                "processing_run_tables", "rejected_records", "schema_drift"}
    r = psql("select string_agg(table_name, ',') from information_schema.tables "
             "where table_schema='metadata'", su, su_pw, dw)
    missing = expected - set(r.stdout.strip().split(","))
    check("postgres metadata tables present", not missing, f"missing={sorted(missing)}" if missing
          else f"{len(expected)} expected tables")
    r = psql("select count(*) from information_schema.tables where table_schema='silver'",
             su, su_pw, dw)
    check("postgres silver tables = 17", r.stdout.strip() == "17", r.stdout.strip())

    etl, etl_pw = ENV["POSTGRES_ETL_USER"], ENV["POSTGRES_ETL_PASSWORD"]
    r = psql("create table silver._smoke(id int); insert into silver._smoke values (1); "
             "insert into metadata.pipeline_runs(run_id, pipeline, entity, mode, status) values "
             "(gen_random_uuid(), 'smoke_test', 'none', 'full', 'success'); "
             "delete from metadata.pipeline_runs where pipeline='smoke_test'; "
             "select 'ok'", etl, etl_pw, dw)
    check("etl_user can write silver + metadata", r.returncode == 0, (r.stdout + r.stderr).strip())

    dbt, dbt_pw = ENV["POSTGRES_DBT_USER"], ENV["POSTGRES_DBT_PASSWORD"]
    r = psql("create table gold._smoke as select * from silver._smoke; select count(*) from gold._smoke",
             dbt, dbt_pw, dw)
    check("dbt_user reads silver, writes gold",
          r.returncode == 0 and r.stdout.strip().splitlines()[-1:] == ["1"],
          (r.stdout + r.stderr).strip())

    bi, bi_pw = ENV["POSTGRES_POWERBI_USER"], ENV["POSTGRES_POWERBI_PASSWORD"]
    r = psql("select count(*) from gold._smoke", bi, bi_pw, dw)
    check("powerbi_ro can read gold", r.returncode == 0 and r.stdout.strip() == "1",
          (r.stdout + r.stderr).strip())
    r = psql("select count(*) from silver._smoke", bi, bi_pw, dw)
    check("powerbi_ro denied on silver", r.returncode != 0 and "permission denied" in r.stderr,
          r.stderr.strip().splitlines()[-1] if r.stderr.strip() else r.stdout.strip())
    r = psql("create table gold._x(i int)", bi, bi_pw, dw)
    check("powerbi_ro cannot create in gold", r.returncode != 0, r.stderr.strip()[:120])
    r = psql("select 1", bi, bi_pw, ENV["POSTGRES_AIRFLOW_DB"])
    check("powerbi_ro cannot connect to airflow DB", r.returncode != 0, r.stderr.strip()[:120])

    psql("drop table if exists gold._smoke", dbt, dbt_pw, dw)
    psql("drop table if exists silver._smoke", etl, etl_pw, dw)


def section_minio() -> None:
    port = ENV["MINIO_API_HOST_PORT"]
    try:
        with urllib.request.urlopen(f"http://localhost:{port}/minio/health/live", timeout=5) as r:
            check("minio /minio/health/live", r.status == 200, f"HTTP {r.status}")
    except Exception as e:  # noqa: BLE001
        check("minio /minio/health/live", False, repr(e))
    code = (
        "import boto3,os;"
        "s3=boto3.client('s3',endpoint_url='http://minio:9000',"
        "aws_access_key_id=os.environ['K'],aws_secret_access_key=os.environ['S'],region_name='us-east-1');"
        "b=os.environ['B'];s3.put_object(Bucket=b,Key='_smoke/host_smoke.json',Body=b'{}');"
        "print(s3.get_object(Bucket=b,Key='_smoke/host_smoke.json')['Body'].read());"
        "s3.delete_object(Bucket=b,Key='_smoke/host_smoke.json');"
        "print('buckets_visible', [x['Name'] for x in s3.list_buckets()['Buckets']])"
    )
    r = compose("exec", "-T", "-e", f"K={ENV['MINIO_ETL_ACCESS_KEY']}",
                "-e", f"S={ENV['MINIO_ETL_SECRET_KEY']}", "-e", f"B={ENV['MINIO_BRONZE_BUCKET']}",
                "airflow-scheduler", "python", "-c", code)
    check("minio etl user put/get/delete in bronze", r.returncode == 0,
          (r.stdout + r.stderr).strip().splitlines()[-1] if (r.stdout + r.stderr).strip() else "")


def section_airflow() -> None:
    port = ENV["AIRFLOW_HOST_PORT"]
    try:
        _, health = http_json(f"http://localhost:{port}/api/v2/monitor/health")
        comps = {k: v.get("status") for k, v in health.items() if isinstance(v, dict)}
        check("airflow /api/v2/monitor/health",
              comps.get("metadatabase") == "healthy" and comps.get("scheduler") == "healthy"
              and comps.get("dag_processor") == "healthy", json.dumps(comps))
    except Exception as e:  # noqa: BLE001
        check("airflow /api/v2/monitor/health", False, repr(e))
    r = compose("exec", "-T", "airflow-scheduler", "airflow", "dags", "list-import-errors",
                "--output", "json")
    check("airflow no DAG import errors", r.returncode == 0 and r.stdout.strip() in ("[]", ""),
          (r.stdout or r.stderr).strip()[:200])
    r = compose("exec", "-T", "airflow-scheduler", "airflow", "dags", "test",
                "smoke_test_connections", timeout=600)
    out = r.stdout + r.stderr
    ok = r.returncode == 0 and "state=success" in out.replace("DagRunState.SUCCESS", "state=success")
    tail = [l for l in out.splitlines() if "check_postgres" in l or "check_minio" in l
            or "DagRun Finished" in l or "state" in l.lower()][-4:]
    check("airflow DAG smoke_test_connections (dags test)", ok, " | ".join(t.strip()[:160] for t in tail))


def section_spark() -> None:
    try:
        _, m = http_json(f"http://localhost:{ENV['SPARK_MASTER_UI_HOST_PORT']}/json/")
        check("spark master ALIVE with >=1 worker",
              m.get("status") == "ALIVE" and m.get("aliveworkers", 0) >= 1,
              f"status={m.get('status')} workers={m.get('aliveworkers')} cores={m.get('cores')} "
              f"memory={m.get('memory')}MB")
    except Exception as e:  # noqa: BLE001
        check("spark master ALIVE with >=1 worker", False, repr(e))
    r = compose("exec", "-T", "airflow-scheduler", "bash", "-c",
                "spark-submit --master \"$SPARK_MASTER_URL\" "
                "--conf spark.driver.host=airflow-scheduler --conf spark.driver.bindAddress=0.0.0.0 "
                "--driver-memory \"$SPARK_DRIVER_MEMORY\" --executor-memory \"$SPARK_EXECUTOR_MEMORY\" "
                "--conf spark.ui.enabled=false "
                "/opt/airflow/spark/jobs/smoke_spark.py", timeout=600)
    lines = [l for l in (r.stdout + r.stderr).splitlines() if l.startswith("SMOKE")]
    check("spark-submit from Airflow to cluster", r.returncode == 0 and "SMOKE spark OK" in r.stdout,
          " | ".join(lines) or (r.stderr.strip().splitlines() or [""])[-1])


def section_dbt() -> None:
    r = compose("exec", "-T", "airflow-scheduler", "bash", "-c",
                "$DBT_BIN --version | head -3 && $DBT_BIN debug --project-dir $DBT_PROJECT_DIR "
                "--profiles-dir $DBT_PROFILES_DIR --log-path /tmp/dbt-logs",
                timeout=300)
    out = r.stdout + r.stderr
    versions = " ".join(l.strip() for l in out.splitlines() if "installed" in l.lower() or "- postgres" in l)
    check("dbt debug (postgres adapter)", r.returncode == 0 and "All checks passed" in out,
          versions[:200] or out.strip().splitlines()[-1:])


def main() -> int:
    t0 = time.time()
    for title, fn in (("Containers", section_containers), ("PostgreSQL", section_postgres),
                      ("MinIO", section_minio), ("Airflow", section_airflow),
                      ("Spark", section_spark), ("dbt", section_dbt)):
        print(f"\n== {title}")
        try:
            fn()
        except Exception as e:  # noqa: BLE001
            check(f"{title} section crashed", False, repr(e))
    failed = [n for n, ok, _ in RESULTS if not ok]
    print(f"\n{len(RESULTS) - len(failed)}/{len(RESULTS)} checks passed in {time.time() - t0:.0f}s")
    if failed:
        print("FAILED: " + "; ".join(failed))
    return 1 if failed else 0


if __name__ == "__main__":
    os.chdir(ROOT)
    sys.exit(main())
