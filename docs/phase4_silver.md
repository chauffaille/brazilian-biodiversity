# Phase 4 – Bronze → Silver (PySpark → PostgreSQL)

**Status:** done, **pending user validation** (2026-11-28).
**Scope:** only the data already in Bronze (353 files from the Phase 3 test). The 2-year historical load is deliberately not run.
**Docker VM:** 5.75 GiB / 4 CPUs. No limits were raised.

## 1. What was built

| Path | Purpose |
|---|---|
| `sql/silver/001_silver_tables.sql` | 17 Silver tables (PKs, 23 FKs, CHECKs, indexes, technical columns) plus 17 `staging.*` tables (`LIKE silver.*`, indexed on `etl_run_id`); `GRANT TEMPORARY` for the merge's temp tables |
| `sql/metadata/003_processing_tables.sql` | `processing_runs`, `processing_run_tables`, `rejected_records`, `schema_drift`; `ingestion_files.processing_run_id` |
| `src/processing/schemas.py` | explicit `StructType` for observation, taxon and place records, plus the list of known-but-ignored fields |
| `src/processing/bronze_reader.py` | executors download `.json.gz` from MinIO (boto3), one JSON line per record (+ `_source_file_path`, `_fetched_at`), per-file key statistics → drift detection |
| `src/processing/transform.py` | flatten, one explode per child table from the same deduplicated frame, snake_case, casts, UTC timestamps, coordinate validation, dedup (latest `updated_at`), `record_hash`, rejects |
| `src/processing/bronze_to_silver.py` | job: batch loop, staging writes, merge, metadata, SIGTERM handling |
| `src/loading/table_specs.py` | columns, PKs, child-sync keys, merge order, stub references (shared by transforms and SQL) |
| `src/loading/staging_writer.py` | JDBC append into `staging.<table>` tagged with `etl_run_id` |
| `src/loading/merge.py` | one-transaction merge: upserts, stubs, child sync, staging cleanup, file status, counts |
| `src/loading/processing_repo.py` | file selection, run start/fail, rejects/drift logging |
| `spark/jobs/run_bronze_to_silver.sh`, `spark/jobs/bronze_to_silver.py` | spark-submit wrapper and entry point |
| `airflow/dags/dag_bronze_to_silver.py` | DAG: `30 * * * *` (`BRONZE_TO_SILVER_SCHEDULE`), `max_active_runs=1`, 2 retries, 3 h timeout, params `batch_size`, `max_batches`, `entities`, `include_loaded` |
| `tests/test_silver_transform.py`, `tests/test_silver_merge.py`, `tests/fixtures/*.json` | Spark transform tests on fixtures cut from real samples (users anonymised); upsert tests on the real Postgres, rolled back |

**Image changes:**
- Airflow: PostgreSQL JDBC driver **42.7.15** at `/opt/jars/postgresql.jar`, pinned and checked with sha1 `b914f940…`.
- Spark: **boto3 1.43.75** in the executor image, so executors read MinIO directly.
- MinIO credentials reach the executors through the `spark-worker` container env, not through spark-submit arguments.

**Spark sizing:** 1 executor × 1 core × 512 MiB (Spark refuses less than 450 MiB), driver 512 MiB in the scheduler container, `spark.sql.shuffle.partitions=4`, AQE on, ANSI off (parse failures become NULL and are handled explicitly), session time zone UTC.

## 2. Processing rules

- **Batch = run = transaction.** Pending files are taken in the order places → taxa → observations (default 120 files per batch). Each batch gets a `run_id`. Its rows go to staging with that `etl_run_id`, and then **one transaction**:
  1. computes the applicable parents (staged version ≥ Silver version);
  2. upserts users, places, taxa, projects, photos, sounds;
  3. inserts stubs for missing referenced users/taxa/places/projects;
  4. syncs `taxon_ancestors` and `taxon_conservation_statuses`;
  5. upserts observations;
  6. deletes, then upserts, the observation children;
  7. deletes the run's staging rows, marks the files `loaded`, and writes the counts.
- **Upsert guard:** `ON CONFLICT DO UPDATE … WHERE target.source_updated_at <= excluded.source_updated_at AND target.record_hash IS DISTINCT FROM excluded.record_hash`. Older versions are ignored. Unchanged rows are not written at all, and are counted as `skipped`.
- **Child sync:** only when the staged observation version is ≥ the Silver one. Children missing from the new version are deleted (identifications, photos links, places, annotations, comments, projects, sounds, field values). Taxon ancestors are only synced for taxa whose new version carries an ancestry.
- **No cross-multiplication:** every child table is one `explode` over the same deduplicated observation frame, which is persisted once per batch.
- **Taxa:** core columns come from the latest version of any source (nested in observations and identifications, `/taxa` records, `/taxa` ancestors). Enrichment columns (`english_common_name`, `establishment_means_brazil`, `iucn_status`) come only from `/taxa` records. Each set has its own hash (`record_hash`, `enrichment_hash`).
- **Stubs (`is_stub = true`):** placeholder rows for referenced ids not loaded yet, so every FK holds. Their `source_updated_at` is `-infinity`, so any real row replaces them.
- **Rejects** go to `metadata.rejected_records` with the Bronze file path:
  - corrupt records, or missing id / user / created_at / updated_at;
  - unknown quality grade;
  - identifications without taxon or user.
  Invalid coordinates are kept but NULLed and logged as a `warning`.
- **Schema drift** goes to `metadata.schema_drift`: `unexpected` top-level fields (neither declared nor known-ignored) and declared fields `missing` from a whole batch.
- **Failures:** a batch that fails or receives SIGTERM is marked `failed`, its staging rows are deleted, and its files stay `pending`. Nothing is re-extracted from the API.

## 3. Tests (real output)

```
docker compose run --rm --no-deps -T --entrypoint python airflow-scheduler -m pytest -q -p no:cacheprovider /opt/airflow/tests
..........................................                               [100%]
42 passed in 150.00s (0:02:30)
```

The new tests (7):
- **Transforms:** column types and UTC conversion (`-03:00` → UTC); child counts equal the source array lengths (no cross-multiplication); dedup keeps the latest version and its children only; the hash is deterministic and changes when content does.
- **Rejects:** missing id → reject with file path; out-of-range coordinates → NULL + warning.
- **Drift:** unexpected / ignored / missing fields.
- **Taxa and places:** taxa enrichment, ancestor closure (always ending with the taxon itself), conservation statuses, place bbox and parent.
- **Merge** (real Postgres, rolled back):
  - first load inserts;
  - an identical reload gives 0 inserts/updates/deletes;
  - a newer version updates and deletes the removed identification;
  - an older version changes nothing;
  - stubs are created; staging is cleaned.

The 35 Phase 3 tests still pass. Smoke test: **27/27** (updated for the new metadata and Silver tables).

## 4. Real run on all 353 Bronze files

### 4.1 First load (2026-11-28, `dag_bronze_to_silver`)

| Batch | Files | Records read | Duration | Inserted | Updated | Skipped | Deleted | Stubs |
|---|---|---|---|---|---|---|---|---|
| 1 (places + taxa) | 120 | 5,117 | 263 s | 65,159 | 0 | 20 | 0 | 180 |
| 2 (taxa + first observations) | 120 | 3,600 | 98 s | 70,175 | 766 | 22,485 | 74 | 8 |
| 3 (observations) | 113 | 18,897 | 292 s | 328,009 | 159 | 85,273 | 68 | 186 |

Processing time was **≈ 11 min** for 353 files. The updated, skipped and deleted rows in the first load are expected: the same observations appear in both the full and the incremental Bronze pages, in different versions.

**What happened in Airflow during this run:**
- The first scheduled attempt died at "Pre Execute", and Airflow retried 5 min later. Before that retry, Silver had just been emptied of my trial batches.
- That run was stopped with SIGTERM at 02:54:44 (marked failed / cleared from the UI) while a third batch was being read. That batch never committed, so its files stayed `pending`, and a manual run at 02:54:52 loaded them.
- Data was not lost or duplicated.
- The stale `running` row was closed as `failed`, and the job now traps SIGTERM.

### 4.2 Idempotency

| Rerun (`--include-loaded`, all 353 files) | Inserted | Updated | Deleted | Duration |
|---|---|---|---|---|
| #1 | 16 | 0 | 16 | 11.6 min |
| #2 (after the closure fix below) | 5,375 | 0 | 0 | 11.6 min |
| **#3** | **0** | **0** | **0** | **12.2 min** (582,300 rows compared, all skipped) |

Rerun #1 found a real data inconsistency. A full `/taxa/{id}` record omits the taxon itself from `ancestor_ids`, but the same taxon nested inside another `/taxa` result includes it (e.g. 84454 *Mahanarva*). The self row of the closure flipped between versions. The closure is now normalised to always end with the taxon itself. Rerun #2 added the 5,375 missing self rows, and rerun #3 is a clean no-op.

### 4.3 Silver after the load

| Table | Rows |
|---|---|
| observations | 16,171 (= distinct ids among 18,367 records in Bronze) |
| identifications | 41,068 |
| observation_photos / photos | 33,638 / 33,622 |
| observation_places | 179,510 |
| annotations | 6,589 |
| comments | 1,045 |
| observation_projects | 1,495 |
| observation_field_values | 387 |
| observation_sounds / sounds | 44 / 44 |
| users | 5,313 (0 stubs) |
| taxa | 11,710 (7,010 enriched; 0 stubs) |
| taxon_ancestors | 129,378 |
| taxon_conservation_statuses | 6,325 |
| places | 2,425 (188 stubs) |
| projects | 186 (all stubs) |

**Integrity:**
- All **23 FK constraints** are enforced and validated.
- Explicit orphan checks found 0 orphans (obs→users, obs→taxa, ident→obs, obs_places→places, obs_photos→photos, ancestors→taxa).
- 0 staging rows left.
- **0 rejects.**
- Drift: only `observations.observation_sounds: missing` in one batch. This is known from Phase 1: the API sometimes omits the key, and `sounds[]` is used instead.

**Content checks:**
- All 16,171 observations are in Brazil (admin_level 0), 16,163 have a state, and 16,171 a municipality.
- 7,831 are research grade and 595 are obscured.
- Taxa: 3,330 have a pt-BR common name, 1,691 an IUCN status, and 912 a Brazilian establishment means.

### 4.4 Memory (`docker stats`, sampled every 5 s over the load and the 3 reruns)

| Container | Peak | Limit |
|---|---|---|
| airflow-scheduler (Spark driver) | **1,091 MiB** | 1,280 MiB |
| spark-worker (executor + Python worker) | **971 MiB** | 1,024 MiB |
| postgres | 372 MiB | 512 MiB |
| airflow-dag-processor | 369 MiB | 768 MiB |
| airflow-apiserver | 337 MiB | 896 MiB |
| minio | 301 MiB | 384 MiB |
| spark-master | 180 MiB | 384 MiB |
| **Total (peak sample)** | **3.29 GiB** | 5.25 GiB |

No executor was lost and no container was OOM-killed. Executors ended `KILLED … interrupted` only at application shutdown.

## 5. Deviations from `docs/silver_data_model.md`

- **`is_stub` column** on users / taxa / places / projects (placeholders for FK integrity).
- **Taxa:** `enrichment_hash`, plus `rank_level` as `numeric(5,1)`.
- **`taxon_ancestors`** has no `ancestor_rank` column. Join `taxa` instead, since ancestor ranks are known only for loaded taxa.
- **`places`** is loaded only from `/places` files. Conservation-status places outside the observation set (e.g. South Africa) are stubs.
- **`projects`** holds only stubs: no `/projects` reference ingestion exists yet (Phase 3 only fetches places and taxa).
- **Staging tables** are created with `LIKE silver.*` instead of a separate design.

## 6. Limitations

- **Memory headroom is thin.** The worker reached 971 of 1,024 MiB and the scheduler 1,091 of 1,280 MiB. Larger batches, or the 1.1 M-observation historical load, need smaller batches (`batch_size`) or more Docker memory.
- **Throughput:** about 1.8 s per Bronze file, and about 12 min for 353 files with 1 executor core. Most of the time goes to JSON parsing and the merge for the big tables (`observation_places`, `taxon_ancestors`, `identifications`).
- **The upsert guard is the one specified.** A newer version with the same hash is skipped without moving `source_updated_at`. In theory, a later older-but-different version could then still be applied. It did not happen with this data.
- **`taxon_conservation_statuses`:** the upsert is scoped to enriched taxa. A status whose `taxon_id` differs from the parent taxon (seen once in a trial batch) is skipped.
- **Projects / extra places** stay stubs until reference ingestion covers them.
- **Deletions in the source** are still not detected (Phase 6).
- **`identifications_count`** in observations counts only non-owner, current identifications. That is why it differs from the identification rows (41,068 rows vs 21,585). This is source semantics, not a load error.

## 7. How to run

```powershell
# all pending Bronze files
docker compose exec airflow-scheduler bash /opt/airflow/spark/jobs/run_bronze_to_silver.sh
# reprocess everything (idempotency check): expect 0 inserted / 0 updated / 0 deleted
docker compose exec airflow-scheduler bash /opt/airflow/spark/jobs/run_bronze_to_silver.sh --include-loaded
# or the DAG (paused at creation)
docker compose exec airflow-scheduler airflow dags trigger dag_bronze_to_silver -c '{"batch_size": 120}'
```

To look at Silver, connect to `localhost:5433`, database `biodiversity_dw`, schema `silver`, as `postgres`, `etl_user` or `dbt_user` (`powerbi_ro` sees only `gold`). Use `count(*)`: GUI row estimates come from lagging statistics.
