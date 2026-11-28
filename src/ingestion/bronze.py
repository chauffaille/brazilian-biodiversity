"""Bronze writer: original API response bytes, gzip-compressed, never overwritten.

Key layout (bucket `bronze`):
    inaturalist/<entity>/year=YYYY/month=MM/day=DD/run_id=<uuid>/page_0001.json.gz
The date is the UTC start date of the pipeline run, so all pages of one run stay together.
"""
from __future__ import annotations

import gzip
import hashlib
import json
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Optional
from urllib.parse import quote


class ObjectExistsError(Exception):
    """Refused to overwrite an existing Bronze object."""


def bronze_key(prefix: str, entity: str, run_started_at: datetime, run_id: str, page: int) -> str:
    if page < 1:
        raise ValueError("page numbers start at 1")
    d = run_started_at
    return (f"{prefix}/{entity}/year={d:%Y}/month={d:%m}/day={d:%d}/"
            f"run_id={run_id}/page_{page:04d}.json.gz")


@dataclass
class StoredObject:
    bucket: str
    key: str
    uri: str
    bytes_raw: int
    bytes_stored: int
    sha256_raw: str


def _ascii_meta(value: Any) -> str:
    """S3 user metadata must be ASCII; keep JSON readable but percent-encode non-ASCII."""
    text = value if isinstance(value, str) else json.dumps(value, sort_keys=True, default=str)
    return quote(text, safe=" ,:=/{}[]\"'_-.@+*")[:1800]


class BronzeWriter:
    def __init__(self, s3_client, bucket: str, prefix: str = "inaturalist") -> None:
        self.s3 = s3_client
        self.bucket = bucket
        self.prefix = prefix

    def exists(self, key: str) -> bool:
        try:
            self.s3.head_object(Bucket=self.bucket, Key=key)
            return True
        except Exception as exc:  # botocore ClientError 404
            code = getattr(exc, "response", {}).get("Error", {}).get("Code")
            if code in ("404", "NoSuchKey", "NotFound"):
                return False
            raise

    def write(self, key: str, body: bytes, metadata: Optional[dict] = None) -> StoredObject:
        if self.exists(key):
            raise ObjectExistsError(f"s3://{self.bucket}/{key} already exists")
        compressed = gzip.compress(body, compresslevel=6, mtime=0)
        sha = hashlib.sha256(body).hexdigest()
        meta = {k: _ascii_meta(v) for k, v in (metadata or {}).items()}
        meta["sha256-raw"] = sha
        meta["bytes-raw"] = str(len(body))
        try:
            # If-None-Match: * -> the server refuses the PUT if the key appeared meanwhile.
            self.s3.put_object(Bucket=self.bucket, Key=key, Body=compressed,
                               ContentType="application/gzip", Metadata=meta, IfNoneMatch="*")
        except Exception as exc:
            code = getattr(exc, "response", {}).get("Error", {}).get("Code")
            if code in ("PreconditionFailed", "412", "ConditionalRequestConflict"):
                raise ObjectExistsError(f"s3://{self.bucket}/{key} already exists") from exc
            raise
        return StoredObject(self.bucket, key, f"s3://{self.bucket}/{key}", len(body),
                            len(compressed), sha)


def make_s3_client(settings):
    import boto3
    from botocore.config import Config

    return boto3.client(
        "s3", endpoint_url=settings.s3_endpoint_url,
        aws_access_key_id=settings.s3_access_key, aws_secret_access_key=settings.s3_secret_key,
        region_name="us-east-1",
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"},
                      retries={"max_attempts": 3, "mode": "standard"}))
