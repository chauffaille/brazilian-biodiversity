"""Read Bronze pages into Spark DataFrames with an explicit schema.

Executors download the .json.gz objects themselves (boto3), so the driver never holds page
contents. Each `results` element becomes one JSON line carrying `_source_file_path` and
`_fetched_at`; per-file field statistics are emitted alongside for schema-drift detection.
"""
from __future__ import annotations

import gzip
import json
import os
from collections import Counter
from dataclasses import dataclass
from typing import Iterable, Iterator

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession

from .schemas import KNOWN_IGNORED, declared_fields, with_meta, SCHEMAS


@dataclass(frozen=True)
class BronzeFile:
    file_path: str        # s3://bucket/key
    entity: str
    fetched_at: str       # ISO-8601 UTC


def _s3_client():
    import boto3
    from botocore.config import Config

    return boto3.client(
        "s3", endpoint_url=os.environ.get("BBI_S3_ENDPOINT_URL", "http://minio:9000"),
        aws_access_key_id=os.environ.get("BBI_S3_ACCESS_KEY"),
        aws_secret_access_key=os.environ.get("BBI_S3_SECRET_KEY"), region_name="us-east-1",
        config=Config(s3={"addressing_style": "path"}, retries={"max_attempts": 5}))


def explode_page(file: BronzeFile, body: bytes) -> Iterator[tuple[str, str]]:
    """Yield ("rec", json_line) for every result and one ("stats", json) per file."""
    doc = json.loads(gzip.decompress(body))
    results = doc.get("results") or []
    keys: Counter = Counter()
    for rec in results:
        if not isinstance(rec, dict):
            continue
        keys.update(rec.keys())
        rec["_source_file_path"] = file.file_path
        rec["_fetched_at"] = file.fetched_at
        yield "rec", json.dumps(rec, ensure_ascii=False, separators=(",", ":"))
    yield "stats", json.dumps({"file": file.file_path, "entity": file.entity,
                               "records": len(results), "keys": dict(keys)})


def _load_partition(files: Iterable[BronzeFile]) -> Iterator[tuple[str, str]]:
    """s3://bucket/key from MinIO; file:///path from local disk (tests)."""
    s3 = None
    for fl in files:
        if fl.file_path.startswith("file://"):
            with open(fl.file_path.removeprefix("file://"), "rb") as fh:
                body = fh.read()
        else:
            s3 = s3 or _s3_client()
            bucket, key = fl.file_path.removeprefix("s3://").split("/", 1)
            body = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
        yield from explode_page(fl, body)


@dataclass
class EntityRead:
    df: DataFrame
    stats: list[dict]


def read_entity(spark: SparkSession, files: list[BronzeFile], entity: str,
                loader=_load_partition) -> EntityRead:
    files = [f for f in files if f.entity == entity]
    if not files:
        return EntityRead(spark.createDataFrame([], with_meta(SCHEMAS[entity])), [])
    sc = spark.sparkContext
    raw = sc.parallelize(files, min(len(files), 64)).mapPartitions(loader)
    raw.persist(StorageLevel.DISK_ONLY)
    stats = [json.loads(s) for kind, s in raw.filter(lambda t: t[0] == "stats").collect()]
    lines = raw.filter(lambda t: t[0] == "rec").map(lambda t: t[1])
    df = spark.read.schema(with_meta(SCHEMAS[entity])).option("mode", "PERMISSIVE") \
        .option("columnNameOfCorruptRecord", "_corrupt_record").json(lines)
    return EntityRead(df, stats)


def detect_drift(entity: str, stats: list[dict]) -> list[dict]:
    """unexpected = top-level field present in data but neither declared nor known-ignored;
    missing = declared field that no record of this batch carried."""
    if not stats:
        return []
    declared = declared_fields(entity)
    known = declared | KNOWN_IGNORED.get(entity, set())
    seen: dict[str, list[str]] = {}
    for s in stats:
        for k in s["keys"]:
            seen.setdefault(k, []).append(s["file"])
    out = []
    for k in sorted(set(seen) - known):
        out.append({"entity": entity, "field_path": k, "drift_type": "unexpected",
                    "file_count": len(seen[k]), "sample_file": seen[k][0]})
    if sum(s["records"] for s in stats):
        for k in sorted(declared - set(seen)):
            out.append({"entity": entity, "field_path": k, "drift_type": "missing",
                        "file_count": 0, "sample_file": stats[0]["file"]})
    return out
