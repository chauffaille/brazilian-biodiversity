"""Reference data: places (/places/{ids}) and taxa (/taxa/{ids}) referenced by the observation
pages already in Bronze. Each id is requested once (metadata.reference_ids)."""
from __future__ import annotations

import gzip
import json
import logging
from datetime import datetime, timezone
from typing import Callable, Iterable, Optional

from .bronze import BronzeWriter
from .config import Settings
from .core import ClientFactory, Run
from .http_client import IngestionError
from .metadata_repo import MetadataRepo

log = logging.getLogger(__name__)

REFERENCE_PIPELINE = "reference_scan"
BATCH_SIZE = {"places": 100, "taxa": 30}


def collect_ids(observations: Iterable[dict]) -> dict[str, set[int]]:
    places: set[int] = set()
    taxa: set[int] = set()
    for o in observations:
        places.update(int(p) for p in (o.get("place_ids") or []))
        if o.get("taxon"):
            taxa.add(int(o["taxon"]["id"]))
        if o.get("community_taxon_id"):
            taxa.add(int(o["community_taxon_id"]))
        for ident in o.get("identifications") or []:
            if ident.get("taxon"):
                taxa.add(int(ident["taxon"]["id"]))
    return {"places": places, "taxa": taxa}


def read_bronze_json(s3_client, uri: str) -> dict:
    bucket, key = uri.removeprefix("s3://").split("/", 1)
    raw = s3_client.get_object(Bucket=bucket, Key=key)["Body"].read()
    return json.loads(gzip.decompress(raw))


def batches(ids: list[int], size: int) -> Iterable[list[int]]:
    for i in range(0, len(ids), size):
        yield ids[i:i + size]


def run_reference(*, settings: Settings, repo: MetadataRepo, writer: BronzeWriter,
                  client_factory: ClientFactory, s3_client,
                  entities: tuple[str, ...] = ("places", "taxa"),
                  max_requests: Optional[int] = None,
                  airflow_dag_id: Optional[str] = None, airflow_run_id: Optional[str] = None,
                  now: Callable[[], datetime] = lambda: datetime.now(timezone.utc)) -> dict:
    scan_started = now().replace(microsecond=0)
    wm = repo.get_watermark(REFERENCE_PIPELINE, "observation_files")
    since = wm.watermark_ts if wm else None
    files = repo.observation_files_registered_between(since, scan_started)
    wanted: dict[str, set[int]] = {"places": set(), "taxa": set()}
    for uri in files:
        found = collect_ids(read_bronze_json(s3_client, uri).get("results") or [])
        for k in wanted:
            wanted[k] |= found[k]
    log.info("scanned %d observation files: %d place ids, %d taxon ids", len(files),
             len(wanted["places"]), len(wanted["taxa"]))

    summary: dict = {"files_scanned": len(files), "runs": {}}
    budget_left = max_requests
    all_ok = True
    for entity in entities:
        todo = sorted(wanted[entity] - repo.known_reference_ids(entity, wanted[entity]))
        run = Run(settings=settings, repo=repo, writer=writer, client_factory=client_factory,
                  pipeline=f"reference_{entity}", entity=entity, mode="reference",
                  params={"ids_to_fetch": len(todo), "since_files": str(since),
                          "max_requests": max_requests},
                  airflow_dag_id=airflow_dag_id, airflow_run_id=airflow_run_id, now=now)
        params = {"locale": settings.locale, "preferred_place_id": settings.place_id} \
            if entity == "taxa" else {}
        complete = True
        try:
            for batch in batches(todo, BATCH_SIZE[entity]):
                if budget_left is not None and budget_left <= 0:
                    complete = False
                    break
                resp = run.client.get(f"/{entity}/" + ",".join(map(str, batch)),
                                      {**params, "per_page": len(batch)})
                if budget_left is not None:
                    budget_left -= 1
                results = resp.json().get("results") or []
                got = {int(r["id"]) for r in results if "id" in r}
                uri = run.store(run.next_page, resp, record_count=len(results),
                                min_id=min(got) if got else None,
                                max_id=max(got) if got else None,
                                total_results=resp.json().get("total_results"),
                                window_key=f"{entity}_by_ids")
                run.next_page += 1
                repo.mark_reference_ids(entity, sorted(got), "fetched", run.run_id, uri)
                missing = sorted(set(batch) - got)
                if missing:
                    repo.mark_reference_ids(entity, missing, "not_found", run.run_id, uri)
        except IngestionError as exc:
            all_ok = False
            summary["runs"][entity] = run.finish("failed", f"{type(exc).__name__}: {exc}")
            continue
        summary["runs"][entity] = {**run.finish("success"), "ids_requested": len(todo),
                                   "complete": complete}
        all_ok = all_ok and complete
    if all_ok:
        # every id found in files registered up to scan_started has been requested
        repo.upsert_watermark(REFERENCE_PIPELINE, "observation_files",
                              run_id=summary["runs"][entities[-1]]["run_id"],
                              watermark_ts=scan_started, status="complete")
    summary["watermark_advanced"] = all_ok
    return summary
