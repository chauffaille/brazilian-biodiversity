# CLAUDE.md – Brazilian Biodiversity Intelligence

A data-engineering portfolio project that ingests Brazilian biodiversity observations from the iNaturalist API v1 into a medallion architecture.

## Working rules

- **Do not move to the next phase without explicit user validation.** The current phase and its status are in `PROJECT_STATUS.md`. Update that file when a phase finishes.
- Work only inside this folder (`C:\Inaturalist`).
- Code, comments, docs and commit messages are in **English**.
- Do not create a remote repository, push, or publish anything unless the user asks.
- Never commit secrets (`.env`, tokens) or raw API payloads that contain user data (see `.gitignore`).

## Architecture decisions (fixed)

| Layer | Storage | Format |
|---|---|---|
| Bronze | MinIO (S3-compatible) | **raw API JSON only**, unchanged bytes |
| Silver | PostgreSQL, schema `silver` | typed relational tables, no `jsonb` |
| Gold | PostgreSQL, schema `gold` | dimensional model / marts |
| Metadata | PostgreSQL, schema `metadata` | runs, watermarks, Bronze file catalogue, request log, DQ results |

- **No Delta Lake, Iceberg, Hudi or Parquet.** JSON lives only in Bronze.
- Source: `https://api.inaturalist.org/v1`, scope `place_id=6878` (Brazil).
- Silver primary keys are the iNaturalist ids. Every Silver table has `etl_created_at`, `etl_updated_at`, `etl_run_id`, `source_updated_at`, `source_file_path`, `record_hash`.

## Decisions taken at Phase 1 validation (2026-11-27)

1. Initial historical load = **research-grade observations of the last 2 years**, configurable (quality grade / date window are parameters).
2. Bronze objects are stored as **`.json.gz`**: the original payload bytes, gzip-compressed. Still JSON, no other format.
3. Deletion reconciliation sweep (`only_id`) is **deferred to Phase 6**.
4. Raw API samples are git-ignored. Only `_summary.json`, `_headers.json` and `_run_meta.json` are committed.
5. **No PostGIS**: plain `latitude` / `longitude` (`double precision`) columns.
6. All-rights-reserved photos (`license_code IS NULL`) are **excluded from Gold photo outputs**.
7. Open: the user still has to read the iNaturalist API recommended-practices page, the API terms and the Terms of Service (they are behind a Cloudflare challenge for scripts).

## Decisions taken at Phase 3 validation (2026-11-28)

1. **Do not run the 2-year historical load for now.** Work only with the data already in Bronze (353 files from the Phase 3 test).
2. Keep the 2 h incremental overlap.
3. No MinIO retention / lifecycle policy for now (deferred).
4. Later (Phase 6/8), the README must document step by step how to run the historical load all the way to Gold.

## Infrastructure (Phase 2)

- `docker-compose.yml` + `.env` (from `.env.example`; `.env` is git-ignored). Details in `docs/phase2_infrastructure.md`.
- PostgreSQL 17.12, one instance: DB `airflow` (Airflow metadata) and DB `biodiversity_dw` (schemas `metadata`, `staging`, `silver`, `gold`). Roles: `airflow`, `etl_user` (metadata/staging/silver), `dbt_user` (reads silver, writes gold), `powerbi_ro` (read-only gold).
- **MinIO is built from the official source** (`infrastructure/minio/Dockerfile`, pinned `RELEASE.*` tags). The official community images were discontinued: `minio/minio` and `minio/mc` are no longer pullable and `quay.io/minio/*` is empty. Do not switch to third-party MinIO images without asking the user.
- Airflow 3.3.2 (LocalExecutor, FAB auth): api-server, scheduler, dag-processor. No triggerer.
- Spark 4.1.4 standalone (master + 1 worker) on a Python 3.12 image, so driver and executors match. Airflow runs `spark-submit` (client mode) via BashOperator. The Spark provider is not installed (pyspark-client conflict).
- dbt-core 1.12.7 + dbt-postgres 1.11.0 in `/opt/dbt-venv` inside the Airflow image (`$DBT_BIN`). Project in `dbt/`.
- The Docker VM on this machine has **5.75 GiB / 4 CPUs**. Keep the stack within the `.env` limits (≈ 5.25 GiB caps, ≈ 1.8 GiB idle measured).
- Commands: `make <target>` or, on Windows without make, `.\scripts\dev.ps1 <target>` (`up`, `down`, `logs`, `ps`, `init`, `smoke-test`, `stats`).

## Ingestion (Phase 3)

- Code in `src/ingestion/` (mounted at `/opt/airflow/src`, on `PYTHONPATH`). It is Airflow-agnostic: DAGs and `python -m ingestion.cli` call `ingestion.runner`. Configured only by env vars (`INAT_*`, `BBI_*`, see `.env.example`).
- Bronze key: `s3://bronze/inaturalist/<entity>/year=YYYY/month=MM/day=DD/run_id=<uuid>/page_0001.json.gz`. The date is the run's UTC start date. Body = the original response bytes, gzip only. **Never overwrite**: HEAD check + `If-None-Match: *` on PUT.
- Order of operations per page: write the object → register it in `metadata.ingestion_files` (status `pending` for Silver) → then move the checkpoint/watermark. Never move a watermark before the data is stored and registered.
- Full load: `created_d1`/`created_d2` windows (UTC, whole days, inclusive), `id_above` checkpoint per window in `metadata.ingestion_watermarks`. Complete windows are skipped unless `force`.
- Incremental: `updated_since = watermark − overlap` (default 2 h). The new watermark is the run start time, written only when the run succeeds. Default incremental quality grade = any.
- Reference data: ids from observation pages in Bronze → `/places/{≤100 ids}`, `/taxa/{≤30 ids}`. Each id is fetched once (`metadata.reference_ids`).
- Every HTTP attempt is logged in `metadata.api_requests`. The daily budget counts these rows (UTC day).
- Unit tests: `tests/` (fakes for HTTP, S3 and the repo). Run them with `make test` / `.\scripts\dev.ps1 test`.
- DAGs `dag_ingest_observations` and `dag_ingest_reference_data` are paused at creation. Unpausing them starts hourly/daily real API traffic.
- Default historical load (research grade, last 2 years) = 1,104,620 observations ≈ 5.5k requests ≈ 3.4 GB gzip (measured 2026-11-28).
- Spark master runs with `spark.worker.timeout=180` (a worker was dropped once after a missed 60 s heartbeat on this VM).

## Silver processing (Phase 4)

- DDL: `sql/silver/001_silver_tables.sql` (17 Silver tables plus matching `staging.*` tables built with `LIKE`). Processing metadata: `sql/metadata/003_processing_tables.sql` (`processing_runs`, `processing_run_tables`, `rejected_records`, `schema_drift`). All migrations are idempotent and are applied by `infrastructure/postgres/init/10_metadata_tables.sh` (`make init`).
- Code: `src/processing/` (explicit StructType schemas, Bronze reader, drift detection, transforms) and `src/loading/` (table specs, JDBC staging writer, SQL merge, metadata access). The spark-submit wrapper is `spark/jobs/run_bronze_to_silver.sh` (client mode, `src/` shipped as a zip with `--py-files`, Postgres JDBC jar at `/opt/jars/postgresql.jar`).
- Executors read Bronze from MinIO with boto3, using credentials from the `spark-worker` container env, never from spark-submit args. Sizing for this VM: 1 executor × 1 core × 512 MiB (the minimum Spark accepts is 450 MiB), 4 shuffle partitions, driver 512 MiB.
- One batch of pending files = one `processing_runs` row = one run-scoped staging load = **one merge transaction**. Files are marked `loaded` only inside that transaction. A failed batch removes its staging rows and leaves its files `pending`; it never re-extracts.
- Upsert: `ON CONFLICT DO UPDATE … WHERE target.source_updated_at <= excluded.source_updated_at AND record_hash IS DISTINCT FROM excluded.record_hash`. Children of an observation are synced (missing ones deleted) only when the staged observation version is ≥ the one in Silver.
- Taxa merge core columns (latest version of any source) and enrichment columns (only `/taxa` records) independently, with `record_hash` + `enrichment_hash`.
- Referenced users / taxa / places / projects that are not loaded yet get `is_stub = true` placeholder rows, so every FK holds. A real row replaces the stub.
- Run it with `dag_bronze_to_silver` (paused at creation, `BRONZE_TO_SILVER_SCHEDULE`), or `docker compose exec airflow-scheduler bash /opt/airflow/spark/jobs/run_bronze_to_silver.sh [--include-loaded] [--entities …]`.
- Real data quirk: full `/taxa/{id}` records omit the taxon itself from `ancestor_ids`, while nested copies include it. The closure is normalised to always end with the taxon itself.
- Tests: `tests/test_silver_transform.py` (local Spark on anonymised fixtures in `tests/fixtures/`, about 4 min) and `tests/test_silver_merge.py` (real Postgres, rolled back). Run them in a one-off container: `docker compose run --rm --no-deps -T --entrypoint python airflow-scheduler -m pytest -q /opt/airflow/tests`.

## Gold (Phase 5)

- dbt project `dbt/` (dbt_utils 1.4.1 via `dbt deps`). Schemas: `gold` (marts, seeds, `mon_*` monitoring views, readable by `powerbi_ro`), `gold_stg` (staging and intermediate views) and `gold_snapshots` (SCD2 snapshots). The last two are internal and invisible to `powerbi_ro`. Created by `sql/gold/001_gold_schemas.sql`, which also grants `dbt_user` TEMPORARY (snapshots and merges need temp tables).
- `generate_schema_name` is overridden: the configured schema is used as-is.
- Facts: `fact_observations` (merge on observation_id) and `fact_identifications` (delete+insert on observation_id) are incremental on `int_observation_changes.last_change_at` (latest Silver etl_updated_at of an observation or its children), with a 2 h look-back (`incremental_lookback_hours`).
- `dim_taxon` = current (type 1) from `snap_taxa`; `dim_taxon_history` = SCD2. Facts join the type-1 dim on `taxon_key` = md5(taxon_id).
- Obscured observations: public lat/lon + accuracy only, and **no municipality** (state level only).
- Photos: only openly licensed photos reach Gold (test `assert_no_all_rights_reserved_photos_in_gold`).
- Orchestration: since Phase 6, `dag_silver_to_gold` is Asset-scheduled on `…/silver/observations_validated`, which `dag_data_quality` emits only when the quality gate passes. Before Phase 6 it was scheduled directly on `…/silver/observations`. `dbt/scripts/run_dbt.py` runs deps, seed, snapshot, run, test and source freshness, and records `metadata.transformation_runs`.
- `dim_date` starts at 1800-01-01: real data has observed_on = 1899-11-29 (client bug, flagged by a warning test).

## Data quality, observability, recovery (Phase 6)

- GX Core **1.25.0** in `/opt/gx-venv` (`$GX_PYTHON -m quality.run`), with an ephemeral context, telemetry off and progress bars off. Checks live in `src/quality/checks.py`; do not duplicate what Postgres constraints or dbt tests already enforce.
- Severity: `error` → exit 2 → `dag_data_quality` fails → asset `…/silver/observations_validated` not emitted → **Gold does not run**. `warn` → recorded only. Row-level findings → `metadata.rejected_records` (`source='data_quality'`). Never drop records silently, and never write JSON quarantine files.
- Asset chain: `dag_bronze_to_silver` / `dag_deletion_sweep` → `…/silver/observations` → `dag_data_quality` → `…/silver/observations_validated` → `dag_silver_to_gold`.
- Pre-merge gate: `check_staging_duplicates` in `src/loading/merge.py` (committed before the merge, raises `StagingDuplicateError`).
- Deletions: `ops.cli deletion-sweep` (id-only, ≤ 200 ids/request, anomaly guard 10 %). The durable record is **`metadata.deleted_observations`**, re-applied at the end of every merge, because deletions are not in Bronze. Gold facts drop deleted observations via post-hooks.
- Observability: JSON logs (`BBI_LOG_FORMAT=json`, `common.logs.setup_logging`), `metadata.v_pipeline_issues` / `gold.mon_pipeline_issues`, `on_failure_callback` → `metadata.task_failures` (`airflow/plugins/bbi_callbacks.py`, add it to every new DAG). Stuck-run thresholds = Airflow execution timeouts (`ops/recovery.py`).
- Runbook: `docs/phase6_quality_observability.md` §7. Historical load step by step: README.

## Power BI (Phase 7, in progress)

- The user's PBIP is `BI/BrazilianBiodiversity.pbip`. It is generated by `BI/tools/build_pbip.py` (TMDL + PBIR; measures in `BI/tools/measures.py`, `nav_measures.py`, `html_mosaic.py`), which backs up to `BI/_backups/<ts>/` before writing. **Close Power BI Desktop before running it.** Guide: `BI/docs/POWERBI_GUIDE.md`.
- Visuals that render HTML use the AppSource visual *HTML Content* inside Power BI (not standalone web pages). Deneb is not used (it blocks remote images).
- Navigation = one page per rank (level 1 visible, 2–8 hidden drillthrough pages). Each has an HTML Content photo board (`BI/tools/html_mosaic.py`; Sampling = `dim_taxon_node[<rank>_name]`). Select a tile + Abrir ▸ (drillthrough button) or right-click › Detalhar. Stacked slicers do not work (a visual on top blocks clicks, even when empty).

## Conventions

- `snake_case` for tables, columns, files, Python identifiers.
- All timestamps are stored as `timestamptz` in **UTC**. The source sends mixed offsets; always parse the offset. `observed_on` stays a local `date`.
- Booleans start with `is_` in Silver (`is_obscured`, `is_current`).
- Empty strings from the source become `NULL` in Silver.

## API usage rules (from Phase 1 evidence)

- At most ~60 req/min (we aim for ≤ 50) and **under 10,000 req/day**. The server sends no rate-limit headers, so the client throttles itself.
- Descriptive `User-Agent` on every request.
- `per_page` max is 200 (larger values are silently capped).
- Never page past `page × per_page = 10,000` (answered with a 403). Use `order_by=id&order=asc` with `id_above`.
- Incremental loads use `updated_since` with an overlap window. The watermark is the run start time and only moves after a successful run.
- Add `locale=pt-BR&preferred_place_id=6878` so nested common names come in Portuguese.
- There is no public deletion feed (`/observations/deleted` needs auth and covers only the caller's own observations).
- Respect licences: `license_code = null` means all rights reserved. Store photo/sound metadata and URLs only, never media bytes.

## Key docs

- `docs/phase1_api_exploration.md` – API findings, limits and ingestion strategy
- `docs/silver_data_model.md` – Silver model, child-sync strategy, metadata schema
- `docs/api_samples/_summary.json` – computed profile; raw samples are regenerated with `python scripts/explore_api.py`
