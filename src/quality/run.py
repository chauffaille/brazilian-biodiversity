"""Run the Silver data-quality suites with Great Expectations and record the results.

    $GX_PYTHON -m quality.run [--trigger asset|manual] [--airflow-run-id ...]

Exit code: 0 = no error-severity failure (warnings allowed), 2 = an error-severity check
failed (Gold must not run), 1 = the checks themselves crashed.
Results -> metadata.data_quality_results (one row per expectation),
row-level findings -> metadata.rejected_records (source='data_quality', deduplicated),
summary -> metadata.dq_runs.
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time
import uuid

from common.db import connect, sqlalchemy_url
from common.logs import setup_logging

from .checks import Check, build_checks

log = logging.getLogger("quality.run")
MAX_ROW_FINDINGS = 10_000


def _gx_expectation(gx, chk: Check):
    E = gx.expectations
    if chk.kind == "not_null":
        return E.ExpectColumnValuesToNotBeNull(column=chk.column)
    if chk.kind == "in_set":
        return E.ExpectColumnValuesToBeInSet(column=chk.column, value_set=list(chk.values))
    if chk.kind == "row_count_min":
        return E.ExpectTableRowCountToBeBetween(min_value=chk.params["min_value"])
    if chk.kind == "unexpected_rows":
        return E.UnexpectedRowsExpectation(unexpected_rows_query=chk.sql, description=chk.description)
    raise ValueError(chk.kind)


def _observed(result: dict) -> str:
    r = result or {}
    for k in ("observed_value", "unexpected_count", "element_count"):
        if r.get(k) is not None:
            return str(r[k])
    return json.dumps(r, default=str)[:500]


def _row_findings(conn, chk: Check) -> list[tuple]:
    schema, table = chk.table.split(".")
    sql = chk.sql.replace("{batch}", f"{schema}.{table}") + f" limit {MAX_ROW_FINDINGS}"
    with conn.cursor() as cur:
        cur.execute(sql)
        return cur.fetchall()


def previous_obs_count(conn):
    with conn.cursor() as cur:
        cur.execute("""select observed_value from metadata.data_quality_results
                       where check_name = 'silver_observations_row_count' and success
                       order by checked_at desc limit 1""")
        row = cur.fetchone()
        return int(row[0]) if row and row[0] and row[0].isdigit() else None


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--trigger", default="manual")
    ap.add_argument("--airflow-run-id")
    ap.add_argument("--freshness-hours", type=int, default=int(os.environ.get("DQ_FRESHNESS_HOURS", "48")))
    ap.add_argument("--backlog-hours", type=int, default=int(os.environ.get("DQ_BACKLOG_HOURS", "2")))
    ap.add_argument("--inject-failing-check", action="store_true",
                    help="add an always-failing error check (proves the Gold gate; tests only)")
    a = ap.parse_args(argv)
    setup_logging()
    os.environ.setdefault("GX_ANALYTICS_ENABLED", "false")   # no usage telemetry to GX servers
    os.environ.setdefault("TQDM_DISABLE", "1")               # no progress bars in task logs
    import great_expectations as gx

    conn = connect()
    dq_run_id = str(uuid.uuid4())
    t0 = time.time()
    with conn.cursor() as cur:
        cur.execute("insert into metadata.dq_runs (dq_run_id, trigger, airflow_run_id) values (%s,%s,%s)",
                    (dq_run_id, a.trigger, a.airflow_run_id))
    try:
        prev = previous_obs_count(conn)
        checks = build_checks(freshness_hours=a.freshness_hours, backlog_hours=a.backlog_hours,
                              previous_obs_count=prev)
        if a.inject_failing_check:
            checks.append(Check("injected_failing_check", "test", "silver.observations", "error",
                                "unexpected_rows", sql="select 1 as x from {batch} limit 1",
                                description="Injected by --inject-failing-check (gate test)."))
        context = gx.get_context(mode="ephemeral")
        try:   # GX renders tqdm progress bars per metric otherwise (noise in task logs)
            from great_expectations.data_context.types.base import ProgressBarsConfig
            context.variables.progress_bars = ProgressBarsConfig(globally=False)
        except Exception:  # noqa: BLE001
            pass
        ds = context.data_sources.add_postgres(name="biodiversity_dw", connection_string=sqlalchemy_url())
        batches = {}
        errors = warnings = 0
        for chk in checks:
            if chk.table not in batches:
                schema, table = chk.table.split(".")
                asset = ds.add_table_asset(name=chk.table.replace(".", "_"), table_name=table,
                                           schema_name=schema)
                batches[chk.table] = asset.add_batch_definition_whole_table("whole").get_batch()
            res = batches[chk.table].validate(_gx_expectation(gx, chk))
            ok = bool(res.success)
            observed = _observed(res.result)
            n_rows = 0
            if not ok and chk.row_level:
                rows = _row_findings(conn, chk)
                n_rows = len(rows)
                with conn.cursor() as cur:
                    cur.executemany(
                        """insert into metadata.rejected_records
                           (run_id, entity, file_path, record_id, severity, reason, source)
                           select %s, %s, %s, %s, %s, %s, 'data_quality'
                           where not exists (select 1 from metadata.rejected_records
                                             where source = 'data_quality' and record_id = %s
                                               and reason = %s)""",
                        [(dq_run_id, ent, fp or "", rid,
                          "reject" if chk.severity == "error" else "warning", chk.name, rid, chk.name)
                         for rid, fp, ent in rows])
            if not ok:
                errors += chk.severity == "error"
                warnings += chk.severity == "warn"
            with conn.cursor() as cur:
                cur.execute(
                    """insert into metadata.data_quality_results
                       (run_id, dq_run_id, check_name, table_name, status, failed_rows, details,
                        suite, expectation, severity, success, observed_value, bronze_file_path)
                       values (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                    (dq_run_id, dq_run_id, chk.name, chk.table,
                     "pass" if ok else ("fail" if chk.severity == "error" else "warn"),
                     n_rows or (None if ok else int(observed) if observed.isdigit() else None),
                     chk.description, chk.suite, type(_gx_expectation(gx, chk)).__name__,
                     chk.severity, ok, observed, None))
            log.info("check %s", chk.name, extra={"dq_run_id": dq_run_id, "suite": chk.suite,
                                                 "severity": chk.severity, "success": ok,
                                                 "observed": observed, "row_findings": n_rows})
        # current row count, kept for the next run's volume-drop check
        with conn.cursor() as cur:
            cur.execute("select count(*) from silver.observations")
            count = cur.fetchone()[0]
            cur.execute("""insert into metadata.data_quality_results
                (run_id, dq_run_id, check_name, table_name, status, suite, expectation, severity,
                 success, observed_value, details)
                values (%s,%s,'silver_observations_row_count','silver.observations','pass',
                        'silver_observations','metric','warn',true,%s,'Row count metric')""",
                        (dq_run_id, dq_run_id, str(count)))
        gate = errors == 0
        status = "failed" if errors else ("warned" if warnings else "passed")
        with conn.cursor() as cur:
            cur.execute("""update metadata.dq_runs set status=%s, gate_passed=%s, checks=%s,
                           errors=%s, warnings=%s, finished_at=now(), error_message=%s
                           where dq_run_id=%s""",
                        (status, gate, len(checks), errors, warnings,
                         None if gate else f"{errors} error-severity check(s) failed", dq_run_id))
        summary = {"dq_run_id": dq_run_id, "status": status, "gate_passed": gate,
                   "checks": len(checks), "errors": errors, "warnings": warnings,
                   "elapsed_s": round(time.time() - t0, 1)}
        print("DATA_QUALITY_SUMMARY " + json.dumps(summary))
        return 0 if gate else 2
    except Exception as exc:  # noqa: BLE001
        log.exception("data quality run crashed")
        with conn.cursor() as cur:
            cur.execute("""update metadata.dq_runs set status='error', gate_passed=false,
                           finished_at=now(), error_message=%s where dq_run_id=%s""",
                        (f"{type(exc).__name__}: {exc}"[:4000], dq_run_id))
        return 1
    finally:
        conn.close()


if __name__ == "__main__":
    sys.exit(main())
