"""Transactional staging -> Silver merge (one transaction per processing run).

Order inside the transaction
1. decide which staged parents are applicable (version >= the one in Silver):
   observations, taxa (core), taxa (enrichment)
2. upsert shared parents: users, places, taxa, projects, photos, sounds
3. insert placeholder ("stub") rows for every referenced user/taxon/place/project still
   missing, so every FK holds
4. child sync of taxa: taxon_ancestors, taxon_conservation_statuses
5. upsert observations
6. child sync of applicable observations: delete children missing from the new version, then
   upsert the staged children
7. delete the run's staging rows, mark the Bronze files loaded, store the counts

Upsert rule: INSERT ... ON CONFLICT (pk) DO UPDATE ... WHERE target.source_updated_at <=
excluded.source_updated_at AND target.record_hash IS DISTINCT FROM excluded.record_hash
-> older versions are ignored, unchanged rows are skipped (no write at all).
"""
from __future__ import annotations

import json
import logging
import time
from dataclasses import dataclass, field

from .table_specs import MERGE_ORDER, SPECS, STUB_PK, STUB_REFERENCES, TableSpec

log = logging.getLogger(__name__)

SILVER, STAGING = "silver", "staging"
APPLIED = {"observations": "_applied_observations", "taxa": "_applied_taxa",
           "taxa_enriched": "_applied_taxa_enriched"}


@dataclass
class TableCounts:
    staged: int = 0
    inserted: int = 0
    updated: int = 0
    deleted: int = 0
    stubs: int = 0

    @property
    def skipped(self) -> int:
        return max(0, self.staged - self.inserted - self.updated)


@dataclass
class MergeResult:
    tables: dict[str, TableCounts] = field(default_factory=dict)
    timings: list[tuple[str, float]] = field(default_factory=list)

    def total(self, attr: str) -> int:
        return sum(getattr(t, attr) for t in self.tables.values())


def _cols(spec: TableSpec) -> list[str]:
    extra = ["enrichment_hash"] if spec.enrichment_columns else []
    return list(spec.columns) + ["etl_run_id", "source_updated_at", "source_file_path",
                                 "record_hash"] + extra


def _q(c: str) -> str:
    return f'"{c}"'


def upsert_sql(spec: TableSpec, filter_applied: str | None = None) -> str:
    t = f"{SILVER}.{spec.name}"
    cols = _cols(spec)
    col_list = ", ".join(_q(c) for c in cols)
    where = ["s.etl_run_id = %(run_id)s"]
    if filter_applied:
        where.append(f"s.{_q(spec.sync_key)} IN (SELECT id FROM {filter_applied})")
    newer = f"{spec.name}.source_updated_at <= EXCLUDED.source_updated_at"
    changed = f"{spec.name}.record_hash IS DISTINCT FROM EXCLUDED.record_hash"
    pk = set(spec.pk)
    sets = []
    if spec.enrichment_columns:     # taxa: core + enrichment merged independently
        enr = set(spec.enrichment_columns) | {"enriched_at", "enrichment_hash"}
        for c in cols:
            if c in pk:
                continue
            if c in enr:
                sets.append(f"{_q(c)} = CASE WHEN EXCLUDED.is_enriched THEN EXCLUDED.{_q(c)} "
                            f"ELSE {spec.name}.{_q(c)} END")
            elif c == "is_enriched":
                sets.append(f"is_enriched = {spec.name}.is_enriched OR EXCLUDED.is_enriched")
            elif c == "source_updated_at":
                sets.append(f"source_updated_at = GREATEST({spec.name}.source_updated_at, "
                            f"EXCLUDED.source_updated_at)")
            else:
                sets.append(f"{_q(c)} = CASE WHEN {newer} THEN EXCLUDED.{_q(c)} "
                            f"ELSE {spec.name}.{_q(c)} END")
        cond = (f"({newer} AND {changed}) OR (EXCLUDED.is_enriched AND "
                f"{spec.name}.enrichment_hash IS DISTINCT FROM EXCLUDED.enrichment_hash AND "
                f"({spec.name}.enriched_at IS NULL OR {spec.name}.enriched_at <= EXCLUDED.enriched_at))")
    else:
        sets = [f"{_q(c)} = EXCLUDED.{_q(c)}" for c in cols if c not in pk]
        cond = f"{newer} AND {changed}"
    sets.append("etl_updated_at = now()")
    return (f"INSERT INTO {t} ({col_list}, etl_created_at, etl_updated_at)\n"
            f"SELECT {', '.join('s.' + _q(c) for c in cols)}, now(), now()\n"
            f"FROM {STAGING}.{spec.name} s WHERE {' AND '.join(where)}\n"
            f"ON CONFLICT ({', '.join(_q(c) for c in spec.pk)}) DO UPDATE SET\n  "
            + ",\n  ".join(sets) + f"\nWHERE {cond}\nRETURNING (xmax = 0) AS inserted")


def child_delete_sql(spec: TableSpec, applied: str) -> str:
    match = " AND ".join(f"s.{_q(c)} = c.{_q(c)}" for c in spec.pk)
    scope = f"c.{_q(spec.sync_key)} IN (SELECT id FROM {applied})"
    if spec.name == "taxon_ancestors":
        # a taxon version without ancestor_ids must not wipe its known ancestry
        scope += (f" AND c.taxon_id IN (SELECT taxon_id FROM {STAGING}.taxon_ancestors "
                  f"WHERE etl_run_id = %(run_id)s)")
    return (f"DELETE FROM {SILVER}.{spec.name} c WHERE {scope} AND NOT EXISTS "
            f"(SELECT 1 FROM {STAGING}.{spec.name} s WHERE s.etl_run_id = %(run_id)s AND {match})")


def stub_sql(table: str) -> str | None:
    refs = [(src, col) for src, col in STUB_REFERENCES[table]]
    pk = STUB_PK[table]
    union = " UNION ".join(
        f"SELECT {_q(col)} AS id FROM {STAGING}.{src} WHERE etl_run_id = %(run_id)s "
        f"AND {_q(col)} IS NOT NULL" for src, col in refs)
    return (f"INSERT INTO {SILVER}.{table} ({pk}, is_stub, etl_run_id, source_updated_at, "
            f"source_file_path, record_hash) SELECT r.id, true, %(run_id)s, '-infinity', "
            f"'stub', repeat('0', 64) FROM ({union}) r ON CONFLICT ({pk}) DO NOTHING")


APPLIED_SQL = {
    "observations": f"""CREATE TEMP TABLE _applied_observations ON COMMIT DROP AS
        SELECT s.observation_id AS id FROM {STAGING}.observations s
        LEFT JOIN {SILVER}.observations t USING (observation_id)
        WHERE s.etl_run_id = %(run_id)s
          AND (t.observation_id IS NULL OR t.source_updated_at <= s.source_updated_at)""",
    "taxa": f"""CREATE TEMP TABLE _applied_taxa ON COMMIT DROP AS
        SELECT s.taxon_id AS id FROM {STAGING}.taxa s
        LEFT JOIN {SILVER}.taxa t USING (taxon_id)
        WHERE s.etl_run_id = %(run_id)s
          AND (t.taxon_id IS NULL OR t.source_updated_at <= s.source_updated_at)""",
    "taxa_enriched": f"""CREATE TEMP TABLE _applied_taxa_enriched ON COMMIT DROP AS
        SELECT s.taxon_id AS id FROM {STAGING}.taxa s
        LEFT JOIN {SILVER}.taxa t USING (taxon_id)
        WHERE s.etl_run_id = %(run_id)s AND s.is_enriched
          AND (t.enriched_at IS NULL OR t.enriched_at <= s.enriched_at)""",
}


class _TimedCursor:
    """Wraps a cursor and records the duration of every statement (first line as label)."""

    def __init__(self, cur, sink: list) -> None:
        self._cur, self._sink = cur, sink

    def execute(self, sql, params=None):
        t0 = time.time()
        self._cur.execute(sql, params)
        self._sink.append((" ".join(sql.split()[:6])[:90], round(time.time() - t0, 3)))

    def __getattr__(self, item):
        return getattr(self._cur, item)


def _count(cur, sql: str, params: dict) -> int:
    cur.execute(sql, params)
    return cur.fetchone()[0]


class StagingDuplicateError(RuntimeError):
    """Staging holds the same primary key twice for one run: the merge would be ambiguous."""


def check_staging_duplicates(conn, run_id: str, *, commit: bool = True) -> dict[str, int]:
    """Pre-merge DQ gate (severity error): duplicate PKs per staging table for this run.
    Results are written to metadata.data_quality_results and committed BEFORE the merge, so
    they survive the rollback of a failing batch."""
    dups: dict[str, int] = {}
    with conn.cursor() as cur:
        for name in MERGE_ORDER:
            pk = ", ".join(_q(c) for c in SPECS[name].pk)
            cur.execute(f"""SELECT count(*) FROM (SELECT 1 FROM {STAGING}.{name}
                            WHERE etl_run_id = %s GROUP BY {pk} HAVING count(*) > 1) d""",
                        (run_id,))
            dups[name] = cur.fetchone()[0]
        cur.executemany(
            """INSERT INTO metadata.data_quality_results (run_id, check_name, table_name, status,
               failed_rows, details, suite, expectation, severity, success, observed_value)
               VALUES (%s, %s, %s, %s, %s, %s, 'staging_premerge', 'unique_primary_key', 'error',
                       %s, %s)""",
            [(run_id, f"staging_{n}_pk_unique", f"staging.{n}", "pass" if d == 0 else "fail", d,
              "No duplicate primary keys in the run's staging rows before the merge",
              d == 0, str(d)) for n, d in dups.items()])
    if commit:
        conn.commit()
    bad = {n: d for n, d in dups.items() if d}
    if bad:
        raise StagingDuplicateError(f"duplicate primary keys in staging for run {run_id}: {bad}")
    return dups


def merge_run(conn, run_id: str, files: list[str], *, commit: bool = True,
              stats: dict | None = None) -> MergeResult:
    """Run the whole merge in ONE transaction on `conn` (autocommit must be off)."""
    p = {"run_id": run_id}
    res = MergeResult()
    check_staging_duplicates(conn, run_id, commit=commit)
    with conn.cursor() as raw_cur:
        cur = _TimedCursor(raw_cur, res.timings)
        for name in MERGE_ORDER:
            res.tables[name] = TableCounts(staged=_count(
                cur, f"SELECT count(*) FROM {STAGING}.{name} WHERE etl_run_id = %(run_id)s", p))
            if res.tables[name].staged:
                cur.execute(f"ANALYZE {STAGING}.{name}")     # fresh stats -> sane join plans
        for key, sql in APPLIED_SQL.items():
            cur.execute(f"DROP TABLE IF EXISTS {APPLIED[key]}")   # several merges per txn (tests)
            cur.execute(sql, p)
            cur.execute(f"ANALYZE {APPLIED[key]}")

        def upsert(name: str, applied: str | None = None) -> None:
            cur.execute(upsert_sql(SPECS[name], applied), p)
            rows = cur.fetchall()
            res.tables[name].inserted += sum(1 for (ins,) in rows if ins)
            res.tables[name].updated += sum(1 for (ins,) in rows if not ins)

        for name in ("users", "places", "taxa", "projects", "photos", "sounds"):
            upsert(name)
        for table in STUB_PK:
            cur.execute(stub_sql(table), p)
            res.tables[table].stubs += cur.rowcount

        for name in ("taxon_ancestors", "taxon_conservation_statuses"):
            spec = SPECS[name]
            applied = APPLIED[spec.sync_parent]
            cur.execute(child_delete_sql(spec, applied), p)
            res.tables[name].deleted += cur.rowcount
            upsert(name, applied)

        upsert("observations")
        children = [n for n in MERGE_ORDER if SPECS[n].sync_parent == "observations"]
        for name in children:                       # deletes first (unique constraints)
            cur.execute(child_delete_sql(SPECS[name], APPLIED["observations"]), p)
            res.tables[name].deleted += cur.rowcount
        for name in children:
            upsert(name, APPLIED["observations"])

        # deletions are not in Bronze: re-apply the durable record (Silver rebuilds stay correct)
        cur.execute("""UPDATE silver.observations o SET is_deleted_in_source = true,
                         deleted_detected_at = d.detected_at, etl_updated_at = now()
                       FROM metadata.deleted_observations d
                       WHERE o.observation_id = d.observation_id AND NOT o.is_deleted_in_source""")
        for name in MERGE_ORDER:
            cur.execute(f"DELETE FROM {STAGING}.{name} WHERE etl_run_id = %(run_id)s", p)
        cur.execute("""UPDATE metadata.ingestion_files SET status = 'loaded',
                       silver_loaded_at = now(), processing_run_id = %(run_id)s
                       WHERE file_path = ANY(%(files)s)""", {**p, "files": files})
        for name, c in res.tables.items():
            cur.execute("""INSERT INTO metadata.processing_run_tables
                (run_id, table_name, staged, inserted, updated, skipped, deleted, stubs)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s)""",
                        (run_id, name, c.staged, c.inserted, c.updated, c.skipped, c.deleted,
                         c.stubs))
        st = stats or {}
        cur.execute("""UPDATE metadata.processing_runs SET status = 'success', finished_at = now(),
                files_processed = %s, records_read = %s, rows_staged = %s, rows_inserted = %s,
                rows_updated = %s, rows_skipped = %s, rows_deleted = %s, rows_rejected = %s,
                stubs_created = %s, params = params || %s::jsonb WHERE run_id = %s""",
                    (len(files), st.get("records_read", 0), res.total("staged"),
                     res.total("inserted"), res.total("updated"), res.total("skipped"),
                     res.total("deleted"), st.get("rejected", 0), res.total("stubs"),
                     json.dumps({"merge": "ok"}), run_id))
    if commit:
        conn.commit()
    return res
