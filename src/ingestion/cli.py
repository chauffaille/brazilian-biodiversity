"""Command line entry point (inside the Airflow container: PYTHONPATH=/opt/airflow/src).

    python -m ingestion.cli full --start-date 2026-11-20 --end-date 2026-11-21
    python -m ingestion.cli incremental --overlap-hours 2
    python -m ingestion.cli reference --max-requests 50
"""
from __future__ import annotations

import argparse
import json
import logging
import sys

from . import runner


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="ingestion")
    sub = p.add_subparsers(dest="cmd", required=True)
    f = sub.add_parser("full")
    f.add_argument("--start-date", required=True)
    f.add_argument("--end-date", required=True)
    f.add_argument("--place-id", type=int)
    f.add_argument("--quality-grade", default="research", help="'' for any")
    f.add_argument("--per-page", type=int)
    f.add_argument("--window-days", type=int, default=1)
    f.add_argument("--max-pages", type=int)
    f.add_argument("--force", action="store_true")
    i = sub.add_parser("incremental")
    i.add_argument("--place-id", type=int)
    i.add_argument("--quality-grade", default="")
    i.add_argument("--per-page", type=int)
    i.add_argument("--overlap-hours", type=float, default=2.0)
    i.add_argument("--initial-lookback-hours", type=float, default=24.0)
    r = sub.add_parser("reference")
    r.add_argument("--entities", default="places,taxa")
    r.add_argument("--max-requests", type=int)
    a = p.parse_args(argv)
    from common.logs import setup_logging
    setup_logging()

    if a.cmd == "full":
        out = runner.observations_full(start_date=a.start_date, end_date=a.end_date,
                                       place_id=a.place_id, quality_grade=a.quality_grade,
                                       per_page=a.per_page, window_days=a.window_days,
                                       max_pages=a.max_pages, force=a.force)
    elif a.cmd == "incremental":
        out = runner.observations_incremental(place_id=a.place_id, quality_grade=a.quality_grade,
                                              per_page=a.per_page, overlap_hours=a.overlap_hours,
                                              initial_lookback_hours=a.initial_lookback_hours)
    else:
        out = runner.reference_data(entities=a.entities.split(","), max_requests=a.max_requests)
    print(json.dumps(out, indent=2, default=str))
    failed = out.get("status") == "failed" or any(
        r.get("status") == "failed" for r in out.get("runs", {}).values())
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
