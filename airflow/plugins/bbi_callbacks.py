"""Airflow callbacks shared by all BBI DAGs (plugins/ is on the DAG processor / worker path).

on_failure_callback writes every failed task try to metadata.task_failures, which feeds
metadata.v_pipeline_issues and the Power BI monitoring page (gold.mon_task_failures).
It must never raise: a broken callback would hide the original failure.
"""
from __future__ import annotations

import logging
import os

log = logging.getLogger(__name__)


def record_task_failure(context) -> None:
    try:
        import psycopg2

        ti = context.get("ti") or context.get("task_instance")
        exc = context.get("exception")
        conn = psycopg2.connect(host=os.environ.get("BBI_PG_HOST", "postgres"),
                                port=int(os.environ.get("BBI_PG_PORT", "5432")),
                                dbname=os.environ.get("BBI_PG_DB", "biodiversity_dw"),
                                user=os.environ.get("BBI_PG_USER", "etl_user"),
                                password=os.environ.get("BBI_PG_PASSWORD", ""),
                                application_name="bbi_airflow_callback", connect_timeout=5)
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute(
                """insert into metadata.task_failures
                   (dag_id, task_id, run_id, try_number, max_tries, exception, log_url)
                   values (%s, %s, %s, %s, %s, %s, %s)""",
                (getattr(ti, "dag_id", None) or context["dag"].dag_id,
                 getattr(ti, "task_id", None), context.get("run_id"),
                 getattr(ti, "try_number", None), getattr(ti, "max_tries", None),
                 (f"{type(exc).__name__}: {exc}" if exc else None) and f"{type(exc).__name__}: {exc}"[:4000],
                 getattr(ti, "log_url", None)))
        conn.close()
    except Exception:  # noqa: BLE001
        log.exception("could not record task failure")


DEFAULT_ARGS = {"on_failure_callback": record_task_failure}
