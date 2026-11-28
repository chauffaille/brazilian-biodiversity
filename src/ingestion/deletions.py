"""Deletion detection sweep (Phase 6).

There is no public deletion feed, so ids are re-checked against the API with an id-only query:
    GET /observations?id=<≤200 ids>&only_id=true&per_page=200
Ids we hold that the API no longer returns are marked `is_deleted_in_source` in Silver (with
`deleted_detected_at`); ids that come back again are restored. The ids checked least recently
(`deletion_checked_at` NULLS FIRST) go first, so successive budget-limited runs cover the whole
table over time.

Safety: if a batch is missing more than `max_missing_ratio` of its ids (an API anomaly, not a
wave of deletions), nothing in that batch is marked and the batch is counted as aborted.
"""
from __future__ import annotations

import logging
import uuid
from datetime import datetime, timezone
from typing import Callable

from .config import Settings
from .http_client import IngestionError

log = logging.getLogger(__name__)
BATCH = 200


class DeletionRepo:
    """SQL access for the sweep (psycopg2 connection, autocommit)."""

    def __init__(self, conn) -> None:
        self.conn = conn

    def start(self, run_id: str, max_requests: int) -> None:
        self.run_id = run_id
        with self.conn.cursor() as cur:
            cur.execute("""insert into metadata.pipeline_runs (run_id, pipeline, entity, mode, params)
                           values (%s, 'deletion_sweep', 'observations', 'maintenance',
                                   jsonb_build_object('max_requests', %s))""", (run_id, max_requests))
            cur.execute("insert into metadata.deletion_checks (run_id, max_requests) values (%s, %s)",
                        (run_id, max_requests))

    def ids_to_check(self, limit: int) -> list[int]:
        with self.conn.cursor() as cur:
            cur.execute("""select observation_id from silver.observations
                           order by deletion_checked_at nulls first, observation_id limit %s""", (limit,))
            return [r[0] for r in cur.fetchall()]

    def apply(self, checked: list[int], missing: list[int], present: list[int]) -> tuple[int, int]:
        with self.conn.cursor() as cur:
            cur.execute("update silver.observations set deletion_checked_at = now() "
                        "where observation_id = any(%s)", (checked,))
            cur.execute("""update silver.observations set is_deleted_in_source = true,
                             deleted_detected_at = coalesce(deleted_detected_at, now()),
                             etl_updated_at = now()
                           where observation_id = any(%s) and not is_deleted_in_source""", (missing,))
            deleted = cur.rowcount
            cur.execute("""insert into metadata.deleted_observations (observation_id, run_id)
                           select unnest(%s::bigint[]), %s on conflict (observation_id) do nothing""",
                        (missing, self.run_id))
            cur.execute("delete from metadata.deleted_observations where observation_id = any(%s)",
                        (present,))
            cur.execute("""update silver.observations set is_deleted_in_source = false,
                             deleted_detected_at = null, etl_updated_at = now()
                           where observation_id = any(%s) and is_deleted_in_source""", (present,))
            return deleted, cur.rowcount

    def finish(self, run_id: str, status: str, stats: dict, error: str | None = None) -> None:
        with self.conn.cursor() as cur:
            cur.execute("""update metadata.deletion_checks set status=%s, finished_at=now(),
                           requests_made=%s, ids_checked=%s, deleted_found=%s, restored=%s,
                           batches_aborted=%s, error_message=%s where run_id=%s""",
                        (status, stats["requests"], stats["ids_checked"], stats["deleted"],
                         stats["restored"], stats["aborted"], error, run_id))
            cur.execute("""update metadata.pipeline_runs set status=%s, finished_at=now(),
                           requests_made=%s, records_written=%s, error_message=%s where run_id=%s""",
                        ("success" if status == "success" else "failed", stats["requests"],
                         stats["deleted"] + stats["restored"], error, run_id))


def run_deletion_sweep(*, settings: Settings, repo, client_factory: Callable, max_requests: int = 50,
                       max_missing_ratio: float = 0.10) -> dict:
    run_id = str(uuid.uuid4())
    repo.start(run_id, max_requests)
    client = client_factory(run_id)
    stats = {"run_id": run_id, "requests": 0, "ids_checked": 0, "deleted": 0, "restored": 0,
             "aborted": 0, "deleted_ids": []}
    ids = repo.ids_to_check(max_requests * BATCH)
    started = datetime.now(timezone.utc)
    try:
        for i in range(0, len(ids), BATCH):
            batch = ids[i:i + BATCH]
            resp = client.get("/observations", {"id": ",".join(map(str, batch)), "only_id": "true",
                                                "per_page": BATCH})
            stats["requests"] = client.requests_made
            found = {int(r["id"]) for r in resp.json().get("results") or [] if "id" in r}
            missing = sorted(set(batch) - found)
            if len(missing) > max(2, max_missing_ratio * len(batch)):
                stats["aborted"] += 1
                log.warning("batch aborted: %d of %d ids missing (anomaly guard)", len(missing),
                            len(batch), extra={"run_id": run_id})
                continue
            deleted, restored = repo.apply(batch, missing, sorted(found & set(batch)))
            stats["ids_checked"] += len(batch)
            stats["deleted"] += deleted
            stats["restored"] += restored
            stats["deleted_ids"] += missing
            log.info("batch checked", extra={"run_id": run_id, "ids": len(batch), "missing": len(missing)})
    except IngestionError as exc:
        stats["requests"] = client.requests_made
        repo.finish(run_id, "failed", stats, f"{type(exc).__name__}: {exc}")
        return {**stats, "status": "failed", "error": str(exc)}
    stats["requests"] = client.requests_made
    repo.finish(run_id, "success", stats)
    stats["seconds"] = round((datetime.now(timezone.utc) - started).total_seconds(), 1)
    return {**stats, "status": "success"}
