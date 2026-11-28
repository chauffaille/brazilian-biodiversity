"""Bronze -> staging -> Silver job (run with spark-submit, see spark/jobs/bronze_to_silver.py).

One batch of pending Bronze files = one processing run = one run_id = one merge transaction.
A failed batch leaves its files `pending` and removes its staging rows; it never triggers
re-extraction from the API.
"""
from __future__ import annotations

import argparse
import json
import logging
import signal
import time
import uuid

from pyspark import StorageLevel
from pyspark.sql import SparkSession

from loading.merge import merge_run
from loading.processing_repo import (PgConfig, cleanup_staging, fail_run, log_drift,
                                     log_rejects, select_files, start_run)
from loading.staging_writer import write_staging
from loading.table_specs import MERGE_ORDER

from .bronze_reader import BronzeFile, detect_drift, read_entity
from .transform import build_silver_frames

log = logging.getLogger("bronze_to_silver")
MAX_REJECTS_LOGGED = 10_000


class Terminated(Exception):
    """SIGTERM (e.g. Airflow task killed): fail the batch cleanly instead of leaving it running."""


def _on_sigterm(signum, frame):
    raise Terminated(f"received signal {signum}")


def run_batch(spark: SparkSession, pg: PgConfig, files: list[dict], *, params: dict,
              airflow_dag_id=None, airflow_run_id=None) -> dict:
    run_id = str(uuid.uuid4())
    conn = pg.connect()
    t0 = time.time()
    start_run(conn, run_id, {**params, "files": len(files)}, airflow_dag_id, airflow_run_id)
    bf = [BronzeFile(f["file_path"], f["entity"], f["fetched_at"]) for f in files]
    try:
        reads, drift = {}, []
        for entity in ("observations", "taxa", "places"):
            r = read_entity(spark, bf, entity)
            if r.stats:
                r.df.persist(StorageLevel.DISK_ONLY)
                reads[entity] = r.df
                drift += detect_drift(entity, r.stats)
        records_read = sum(df.count() for df in reads.values())
        if drift:
            log_drift(conn, run_id, drift)
        frames, rejects = build_silver_frames(reads.get("observations"), reads.get("taxa"),
                                              reads.get("places"))
        n_rejects = 0
        if rejects is not None:
            rows = [r.asDict() for r in rejects.limit(MAX_REJECTS_LOGGED).collect()]
            n_rejects = sum(1 for r in rows if r["severity"] == "reject")
            if rows:
                log_rejects(conn, run_id, rows)
        t_stage = time.time()
        for name in MERGE_ORDER:
            if name in frames:
                t1 = time.time()
                write_staging(frames[name], name, run_id, pg)
                log.info("staged %s in %.1fs", name, time.time() - t1)
        t_merge = time.time()
        log.info("staging done in %.1fs", t_merge - t_stage)
        res = merge_run(conn, run_id, [f.file_path for f in bf],
                        stats={"records_read": records_read, "rejected": n_rejects})
        out = {"run_id": run_id, "status": "success", "files": len(bf),
               "records_read": records_read, "rejected": n_rejects,
               "drift": [f"{d['entity']}.{d['field_path']}:{d['drift_type']}" for d in drift],
               "seconds": round(time.time() - t0, 1),
               "tables": {k: {"staged": v.staged, "inserted": v.inserted, "updated": v.updated,
                              "skipped": v.skipped, "deleted": v.deleted, "stubs": v.stubs}
                          for k, v in res.tables.items()}}
        out["seconds_merge"] = round(time.time() - t_merge, 1)
        out["slowest_sql"] = sorted(res.timings, key=lambda t: -t[1])[:6]
        out["seconds_read_transform_stage"] = round(t_merge - t0, 1)
        log.info("batch done: %s", json.dumps(out))
        return out
    except Exception as exc:
        log.exception("batch %s failed", run_id)
        fail_run(conn, run_id, f"{type(exc).__name__}: {exc}")
        cleanup_staging(conn, run_id, MERGE_ORDER)
        raise
    finally:
        for df in locals().get("reads", {}).values():
            df.unpersist()
        spark.catalog.clearCache()
        for rdd in list(spark.sparkContext._jsc.getPersistentRDDs().values()):
            rdd.unpersist()   # the raw Bronze line RDDs of this batch
        conn.close()


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--batch-size", type=int, default=120, help="Bronze files per batch")
    ap.add_argument("--max-batches", type=int, default=0, help="0 = until no pending files")
    ap.add_argument("--include-loaded", action="store_true",
                    help="reprocess files already loaded (idempotency check / backfill)")
    ap.add_argument("--entities", default="places,taxa,observations")
    ap.add_argument("--airflow-dag-id")
    ap.add_argument("--airflow-run-id")
    a = ap.parse_args(argv)
    from common.logs import setup_logging
    setup_logging()
    signal.signal(signal.SIGTERM, _on_sigterm)
    spark = SparkSession.builder.appName("bbi_bronze_to_silver").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    pg = PgConfig()
    results, done = [], []
    params = {"batch_size": a.batch_size, "include_loaded": a.include_loaded}
    while True:
        with pg.connect() as conn:
            files = select_files(conn, batch_size=a.batch_size, include_loaded=a.include_loaded,
                                 entities=tuple(a.entities.split(",")), exclude=tuple(done))
        if not files:
            break
        results.append(run_batch(spark, pg, files, params=params,
                                 airflow_dag_id=a.airflow_dag_id,
                                 airflow_run_id=a.airflow_run_id))
        done += [f["file_path"] for f in files]
        if a.max_batches and len(results) >= a.max_batches:
            break
    summary = {"batches": len(results), "files": sum(r["files"] for r in results),
               "inserted": sum(t["inserted"] for r in results for t in r["tables"].values()),
               "updated": sum(t["updated"] for r in results for t in r["tables"].values()),
               "deleted": sum(t["deleted"] for r in results for t in r["tables"].values()),
               "rejected": sum(r["rejected"] for r in results)}
    print("BRONZE_TO_SILVER_SUMMARY " + json.dumps(summary))
    for r in results:
        print("BRONZE_TO_SILVER_BATCH " + json.dumps(r))
    spark.stop()
    return 0
