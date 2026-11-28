# Brazilian Biodiversity Intelligence

A data-engineering portfolio project that builds a medallion pipeline (Bronze → Silver → Gold) for biodiversity observations made in Brazil, using the public [iNaturalist API v1](https://api.inaturalist.org/v1/docs/).

- **Bronze:** raw API JSON in MinIO
- **Silver / Gold:** PostgreSQL
- **Source scope:** `place_id=6878` (Brazil), about 5.8 million observations

> Status: Phases 1–5 validated. Phase 6 (data quality, observability, recovery) is done and pending validation. See [PROJECT_STATUS.md](PROJECT_STATUS.md).

## Local stack

PostgreSQL 17 · MinIO · Airflow 3.3 (LocalExecutor) · Spark 4.1 (master + 1 worker) · dbt Core 1.12. Details and measured memory: [docs/phase2_infrastructure.md](docs/phase2_infrastructure.md).

```powershell
Copy-Item .env.example .env      # replace every change_me
.\scripts\dev.ps1 up             # or: make up
.\scripts\dev.ps1 smoke-test     # or: make smoke-test
```

UIs: Airflow http://localhost:8080 · MinIO console http://localhost:9001 · Spark http://localhost:8081

**Note on MinIO:** MinIO no longer publishes community container images (`minio/minio` / `minio/mc` cannot be pulled any more). This project builds MinIO server and `mc` from the official AGPL-3.0 source at pinned release tags (`infrastructure/minio/Dockerfile`). The upstream repository is archived, so these builds get no new security fixes. The stack is meant for local use only.

## Docs

- [Phase 1 – API exploration](docs/phase1_api_exploration.md)
- [Silver data model](docs/silver_data_model.md)
- [Phase 2 – Infrastructure](docs/phase2_infrastructure.md)
- [Phase 3 – Bronze ingestion](docs/phase3_ingestion.md)
- [Phase 4 – Silver (PySpark → PostgreSQL)](docs/phase4_silver.md)
- [Phase 5 – Gold (dbt star schema)](docs/phase5_gold.md)
- [Phase 6 – Data quality, observability, recovery (runbook)](docs/phase6_quality_observability.md)

## Running the historical load end to end (Bronze → Silver → quality → Gold)

The default historical load is research-grade observations created in the last 2 years: **≈ 1.1 M observations, ≈ 5.5 k API requests (about 4 h), ≈ 3.4 GB gzip in MinIO**. The API budget is 10 k requests/day, and the client stops at 9 k. A Silver pass takes about 1.8 s per Bronze file (≈ 5.5 k files ≈ 3 h on this 4-CPU VM).

1. **Start the stack and check it.**
   ```powershell
   .\scripts\dev.ps1 up
   .\scripts\dev.ps1 smoke-test        # expect 27/27
   ```
   Optional: give Docker more memory first (Docker Desktop → Settings → Resources). The Spark worker peaks near its 1 GiB limit.

2. **Load Bronze** (API → MinIO, resumable). Run it in slices, so each run stays well inside the daily budget:
   ```powershell
   docker compose exec airflow-scheduler airflow dags unpause dag_ingest_observations
   docker compose exec airflow-scheduler airflow dags trigger dag_ingest_observations -c '{\"mode\": \"full\", \"start_date\": \"2025-11-28\", \"end_date\": \"2026-05-31\"}'
   ```
   - Completed day-windows are skipped. An interrupted window resumes from its `id_above` checkpoint (`metadata.ingestion_watermarks`).
   - Repeat with the next date range (next day if the budget is used up), until `end_date` = yesterday.
   - Watch the progress in `gold.mon_ingestion_runs` and `gold.mon_api_requests_daily`.
   - Unpausing also starts the **hourly incremental** run (`updated_since`, 2 h overlap). Keep it unpaused once the full load is done.

3. **Load reference data** (places and taxa referenced by the new pages):
   ```powershell
   docker compose exec airflow-scheduler airflow dags trigger dag_ingest_reference_data -c '{\"max_requests\": 1500}'
   ```
   Repeat until `ids_requested` is 0. Taxa are the most expensive calls (30 ids per request).

4. **Bronze → Silver → quality → Gold.** Unpause the three chained DAGs:
   ```powershell
   docker compose exec airflow-scheduler airflow dags unpause dag_bronze_to_silver
   docker compose exec airflow-scheduler airflow dags unpause dag_data_quality
   docker compose exec airflow-scheduler airflow dags unpause dag_silver_to_gold
   docker compose exec airflow-scheduler airflow dags trigger dag_bronze_to_silver -c '{\"batch_size\": 120}'
   ```
   - `dag_bronze_to_silver` loads every `pending` Bronze file (batches of 120, one transaction each).
   - On success it emits the Silver asset, which triggers `dag_data_quality` (Great Expectations).
   - If no **error**-severity check fails, the validated asset triggers `dag_silver_to_gold` (dbt).
   - A blocked gate shows as a red `gx_checks` task. Read `gold.mon_data_quality` for the reason.

5. **Deletion sweep** (weekly, budget-limited):
   ```powershell
   docker compose exec airflow-scheduler airflow dags unpause dag_deletion_sweep
   ```
   It re-checks 50 × 200 ids per run by default. Flagged observations leave the Gold facts on the next Gold run.

6. **Verify.**
   ```powershell
   docker compose exec postgres psql -U postgres -d biodiversity_dw -c "select * from gold.mon_pipeline_health"
   docker compose exec postgres psql -U postgres -d biodiversity_dw -c "select * from gold.mon_pipeline_issues"
   ```
   `bronze_files_pending` should be 0, and `mon_pipeline_issues` should show no `stuck_run` or `pending_bronze_file` rows.

If something fails, see the recovery runbook in [docs/phase6_quality_observability.md](docs/phase6_quality_observability.md#runbook). Short version: rerun the failed DAG. Nothing is re-extracted from the API, and checkpoints, `pending` files and the idempotent merges make reruns safe.

## Reproduce the API exploration

```bash
pip install requests
python scripts/explore_api.py          # fetch (~37 requests, ~3 min) + analyze
python scripts/explore_api.py analyze  # recompute docs/api_samples/_summary.json only
```

## Data and licences

Observation data © iNaturalist contributors, under the licence each record carries (mostly CC BY-NC, CC BY, CC0; `null` = all rights reserved). This project stores media metadata and URLs only, never media files.
