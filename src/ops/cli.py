"""Maintenance CLI.

    python -m ops.cli close-stuck [--minutes N]      # close runs stuck in 'running'
    python -m ops.cli issues                          # print metadata.v_pipeline_issues
    python -m ops.cli deletion-sweep --max-requests 50
"""
from __future__ import annotations

import argparse
import json
import sys

from common.db import connect
from common.logs import setup_logging


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="ops")
    sub = ap.add_subparsers(dest="cmd", required=True)
    c = sub.add_parser("close-stuck")
    c.add_argument("--minutes", type=int, help="override every timeout (tests)")
    sub.add_parser("issues")
    d = sub.add_parser("deletion-sweep")
    d.add_argument("--max-requests", type=int, default=50)
    d.add_argument("--max-missing-ratio", type=float, default=0.10)
    a = ap.parse_args(argv)
    setup_logging()
    if a.cmd == "close-stuck":
        from .recovery import close_stuck_runs
        conn = connect()
        out = close_stuck_runs(conn, a.minutes)
        conn.close()
    elif a.cmd == "issues":
        conn = connect()
        with conn.cursor() as cur:
            cur.execute("select issue, layer, ref, detail, since from metadata.v_pipeline_issues "
                        "order by since")
            out = [dict(zip(("issue", "layer", "ref", "detail", "since"), r)) for r in cur.fetchall()]
        conn.close()
    else:
        from ingestion import runner
        out = runner.deletion_sweep(max_requests=a.max_requests, max_missing_ratio=a.max_missing_ratio)
        out["deleted_ids"] = out.get("deleted_ids", [])[:50]
    print(json.dumps(out, indent=2, default=str))
    return 1 if isinstance(out, dict) and out.get("status") == "failed" else 0


if __name__ == "__main__":
    sys.exit(main())
