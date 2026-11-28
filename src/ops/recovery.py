"""Stuck-run detection and closing (Phase 6).

A run row stays `running` forever when its process is killed hard (SIGKILL, container
restart, OOM) before it can record its own failure. After the pipeline's timeout (the same
value as the Airflow execution_timeout) such rows are closed as `failed`, so monitoring is
truthful and nothing waits on them. Closing a row never touches data: checkpoints, Bronze files
and staging rows are left as they are (the next run resumes, and failed Silver batches clean
their own staging rows; leftovers are cleaned here too).
"""
from __future__ import annotations

import logging
import os

log = logging.getLogger(__name__)

# table, id column, timeout env var, default minutes
TARGETS = [
    ("metadata.pipeline_runs", "run_id", "STUCK_INGESTION_MINUTES", 360),
    ("metadata.processing_runs", "run_id", "STUCK_SILVER_MINUTES", 180),
    ("metadata.transformation_runs", "run_id", "STUCK_GOLD_MINUTES", 60),
    ("metadata.deletion_checks", "run_id", "STUCK_DELETION_MINUTES", 60),
    ("metadata.dq_runs", "dq_run_id", "STUCK_DQ_MINUTES", 30),
]
STAGING_TABLES = ["users", "places", "taxa", "projects", "photos", "sounds", "observations",
                  "taxon_ancestors", "taxon_conservation_statuses", "observation_photos",
                  "observation_sounds", "identifications", "observation_places", "annotations",
                  "comments", "observation_projects", "observation_field_values"]


def close_stuck_runs(conn, override_minutes: int | None = None) -> dict:
    """Close every `running` row older than its timeout. Returns {table: [ids]}."""
    closed: dict[str, list[str]] = {}
    with conn.cursor() as cur:
        for table, idcol, env, default in TARGETS:
            minutes = override_minutes if override_minutes is not None else int(os.environ.get(env, default))
            status = "error" if table == "metadata.dq_runs" else "failed"
            cur.execute(
                f"""update {table} set status = %s, finished_at = now(),
                        error_message = coalesce(error_message || ' | ', '') ||
                          'closed by stuck-run detector: still running after ' || %s || ' min'
                    where status = 'running' and started_at < now() - make_interval(mins => %s)
                    returning {idcol}::text""", (status, minutes, minutes))
            ids = [r[0] for r in cur.fetchall()]
            if ids:
                closed[table] = ids
                log.warning("closed stuck runs", extra={"table": table, "runs": ids})
        # staging rows left by a hard-killed Silver batch
        silver_ids = closed.get("metadata.processing_runs", [])
        if silver_ids:
            for t in STAGING_TABLES:
                cur.execute(f"delete from staging.{t} where etl_run_id::text = any(%s)", (silver_ids,))
    return closed
