"""Driver-side access to metadata tables for Bronze -> Silver processing."""
from __future__ import annotations

import json
import os
from dataclasses import dataclass

ENTITY_ORDER = {"places": 0, "taxa": 1, "observations": 2}


@dataclass(frozen=True)
class PgConfig:
    host: str = os.environ.get("BBI_PG_HOST", "postgres")
    port: int = int(os.environ.get("BBI_PG_PORT", "5432"))
    dbname: str = os.environ.get("BBI_PG_DB", "biodiversity_dw")
    user: str = os.environ.get("BBI_PG_USER", "etl_user")
    password: str = os.environ.get("BBI_PG_PASSWORD", "")

    @property
    def jdbc_url(self) -> str:
        return f"jdbc:postgresql://{self.host}:{self.port}/{self.dbname}"

    def connect(self, autocommit: bool = False):
        import psycopg2

        conn = psycopg2.connect(host=self.host, port=self.port, dbname=self.dbname,
                                user=self.user, password=self.password,
                                application_name="bbi_bronze_to_silver")
        conn.autocommit = autocommit
        return conn


def select_files(conn, *, batch_size: int, include_loaded: bool = False,
                 entities: tuple[str, ...] = ("places", "taxa", "observations"),
                 exclude: tuple[str, ...] = ()) -> list[dict]:
    """Pending Bronze files, reference entities first, oldest first."""
    statuses = ["pending", "loaded"] if include_loaded else ["pending"]
    with conn.cursor() as cur:
        cur.execute(
            """select file_path, entity, fetched_at from metadata.ingestion_files
               where status = any(%s) and entity = any(%s) and record_count > 0
                 and not (file_path = any(%s))
               order by case entity when 'places' then 0 when 'taxa' then 1 else 2 end,
                        registered_at, file_path
               limit %s""", (statuses, list(entities), list(exclude), batch_size))
        return [{"file_path": r[0], "entity": r[1],
                 "fetched_at": r[2].isoformat()} for r in cur.fetchall()]


def start_run(conn, run_id: str, params: dict, airflow_dag_id=None, airflow_run_id=None) -> None:
    with conn.cursor() as cur:
        cur.execute("""insert into metadata.processing_runs
                       (run_id, status, params, airflow_dag_id, airflow_run_id)
                       values (%s, 'running', %s, %s, %s)""",
                    (run_id, json.dumps(params), airflow_dag_id, airflow_run_id))
    conn.commit()


def fail_run(conn, run_id: str, error: str) -> None:
    conn.rollback()
    with conn.cursor() as cur:
        cur.execute("""update metadata.processing_runs set status='failed', finished_at=now(),
                       error_message=%s where run_id=%s""", (error[:4000], run_id))
    conn.commit()


def cleanup_staging(conn, run_id: str, tables) -> None:
    with conn.cursor() as cur:
        for t in tables:
            cur.execute(f"delete from staging.{t} where etl_run_id = %s", (run_id,))
    conn.commit()


def log_drift(conn, run_id: str, rows: list[dict]) -> None:
    with conn.cursor() as cur:
        cur.executemany(
            """insert into metadata.schema_drift (run_id, entity, field_path, drift_type,
               file_count, sample_file) values (%s,%s,%s,%s,%s,%s)""",
            [(run_id, r["entity"], r["field_path"], r["drift_type"], r["file_count"],
              r["sample_file"]) for r in rows])
    conn.commit()


def log_rejects(conn, run_id: str, rows: list) -> None:
    with conn.cursor() as cur:
        cur.executemany(
            """insert into metadata.rejected_records (run_id, entity, file_path, record_id,
               severity, reason, raw_excerpt) values (%s,%s,%s,%s,%s,%s,%s)""",
            [(run_id, r["entity"], r["file_path"], r["record_id"], r["severity"], r["reason"],
              r["raw_excerpt"] or None) for r in rows])
    conn.commit()
