"""Structured logging for every BBI job (ingestion, Spark driver, data quality, deletion sweep).

BBI_LOG_FORMAT=json (default in the containers) -> one JSON object per line, e.g.
  {"ts": "2026-11-28T12:00:00.123Z", "level": "INFO", "logger": "ingestion.core",
   "msg": "stored ...", "run_id": "...", "pipeline": "..."}
Anything passed via `extra={...}` is merged into the JSON object.
"""
from __future__ import annotations

import json
import logging
import os
import sys
from datetime import datetime, timezone

_RESERVED = set(vars(logging.LogRecord("", 0, "", 0, "", (), None)).keys()) | {"message", "asctime"}


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        out = {
            "ts": datetime.fromtimestamp(record.created, tz=timezone.utc).isoformat(timespec="milliseconds"),
            "level": record.levelname,
            "logger": record.name,
            "msg": record.getMessage(),
        }
        out.update({k: v for k, v in record.__dict__.items() if k not in _RESERVED and not k.startswith("_")})
        if record.exc_info:
            out["exc"] = self.formatException(record.exc_info)
        return json.dumps(out, default=str, ensure_ascii=False)


def setup_logging(level: str | None = None) -> None:
    level = level or os.environ.get("BBI_LOG_LEVEL", "INFO")
    handler = logging.StreamHandler(sys.stdout)
    if os.environ.get("BBI_LOG_FORMAT", "text").lower() == "json":
        handler.setFormatter(JsonFormatter())
    else:
        handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s"))
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(level)
    for noisy in ("py4j", "botocore", "urllib3", "great_expectations"):
        logging.getLogger(noisy).setLevel(logging.WARNING)
