# Brazilian Biodiversity Intelligence

End-to-end data engineering project: biodiversity observations made in Brazil are pulled from the public
[iNaturalist API](https://api.inaturalist.org/v1/docs/), stored in a **medallion architecture**
(Bronze → Silver → Gold), validated by a **data-quality gate**, orchestrated by **Airflow**, and served
through a **Next.js** photo explorer that reads the Gold layer live.

![Species explorer](fotos/01-mosaico-reinos.png)

## Highlights

- **Immutable Bronze.** Every API page is stored once, byte for byte (`.json.gz` in MinIO). Reprocessing never calls the API again.
- **Idempotent Silver.** PySpark + transactional `UPSERT` per batch: reprocessing all files gives 0 inserts, 0 updates, 0 deletes.
- **Quality as a gate.** Great Expectations runs on Silver; an error-severity check stops Gold from running (Airflow Assets).
- **Dimensional Gold.** dbt star schema with SCD2 history, aggregates and 100+ tests.
- **Failure recovery, tested.** Runs killed mid-batch resume from checkpoints; stuck runs are detected and closed.
- **Licences respected.** Only Creative Commons photos reach Gold, always shown with credit.

## Architecture

```mermaid
flowchart LR
    API["iNaturalist API<br/><i>REST · JSON</i>"] --> B
    B["Bronze<br/><i>MinIO · raw .json.gz</i>"] --> S
    S["Silver<br/><i>PySpark → PostgreSQL</i>"] --> Q
    Q{"Quality gate<br/><i>Great Expectations</i>"} -- pass --> G
    G["Gold<br/><i>dbt · star schema</i>"] --> F["Next.js frontend"]
    G --> P["Power BI"]
    M[("metadata<br/>runs · watermarks · DQ")] -.- B & S & Q & G
```

| Layer | What happens | Stack |
|---|---|---|
| **Source** | Public API filtered to Brazil (`place_id=6878`), self-throttled to ≤ 50 req/min and < 10k req/day | iNaturalist API |
| **Bronze** | Each API page saved as it arrived, never overwritten. Incremental loads by `updated_since` with a 2 h overlap; full loads resume from an `id_above` checkpoint | Python, requests, boto3, MinIO (S3) |
| **Silver** | Explicit schemas, schema-drift detection, staging + one merge transaction per batch; 17 typed tables, no `jsonb` | PySpark, PostgreSQL, psycopg2 |
| **Quality** | Checks on coordinates, dates, volumes and duplicates. Errors block Gold; findings are recorded, never silently dropped | Great Expectations |
| **Gold** | Facts, dimensions, SCD2 history, aggregates and `mon_*` monitoring views | dbt Core, dbt_utils, PostgreSQL |
| **Serving** | Read-only role (`powerbi_ro`); web explorer and portfolio page | Next.js, Power BI |
| **Platform** | Asset-driven DAG chain, containerised stack, unit tests | Airflow 3, Docker Compose, pytest |

![Architecture page](fotos/04-projeto-arquitetura.png)

## Orchestration

```
dag_ingest_observations ─┐
dag_ingest_reference_data┘→ Bronze → dag_bronze_to_silver ──(asset: silver/observations)──▶
dag_data_quality ──(asset: observations_validated)──▶ dag_silver_to_gold
dag_deletion_sweep (weekly) ──▶ silver/observations
```

![DAGs and engineering decisions](fotos/05-projeto-orquestracao.png)

## Frontend

A Next.js app in [`frontend/`](frontend/) reads the Gold layer live:

- **Explore species:** a photo mosaic from kingdom down to species; tile size follows the number of records.
- **Species gallery:** every openly licensed photo of a species, with credit, licence, date, place and a link to iNaturalist.
- **Data project:** architecture, live layer numbers and DAG status (Airflow REST API, with a fallback to the `metadata` schema).

| Level page | Species popup |
|---|---|
| ![Level](fotos/02-nivel-borboletas.png) | ![Popup](fotos/03-popup-especie.png) |

Setup: [frontend/README.md](frontend/README.md).

## Numbers (current sample load)

| | |
|---|---|
| Observations | 17,367 |
| Species | 3,974 |
| Open-licence photos | 28,300 |
| Identifications | 44,369 |
| Bronze files | 360 (≈ 88 MB gzip) |
| Data-quality checks | 32 |

The full 2-year historical load is about 1.1 M observations (see below).

## Getting started

```powershell
Copy-Item .env.example .env      # replace every change_me
.\scripts\dev.ps1 up             # or: make up
.\scripts\dev.ps1 smoke-test     # or: make smoke-test
```

UIs: Airflow http://localhost:8080 · MinIO console http://localhost:9001 · Spark http://localhost:8081

Frontend (Windows): double-click `frontend\start-frontend.cmd`, then open http://localhost:3000.

**Note on MinIO:** MinIO no longer publishes community container images (`minio/minio` / `minio/mc` cannot be pulled any more). This project builds MinIO server and `mc` from the official AGPL-3.0 source at pinned release tags (`infrastructure/minio/Dockerfile`). The upstream repository is archived, so these builds get no new security fixes. The stack is meant for local use only.

### Historical load, end to end (Bronze → Silver → quality → Gold)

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

### Reproduce the API exploration

```bash
pip install requests
python scripts/explore_api.py          # fetch (~37 requests, ~3 min) + analyze
python scripts/explore_api.py analyze  # recompute docs/api_samples/_summary.json only
```

## Repository layout

```
airflow/          DAGs and failure callback
src/              ingestion, Silver processing/loading, data quality, ops (Python)
spark/            spark-submit wrapper
dbt/              Gold models, snapshots, seeds and tests
sql/              idempotent DDL for metadata / silver / gold schemas
infrastructure/   Dockerfiles and Postgres init scripts
frontend/         Next.js explorer and portfolio page
tests/            unit and integration tests
docs/             phase-by-phase design notes and runbook
fotos/            screenshots
```

## Docs

- [Phase 1 – API exploration](docs/phase1_api_exploration.md)
- [Silver data model](docs/silver_data_model.md)
- [Phase 2 – Infrastructure](docs/phase2_infrastructure.md)
- [Phase 3 – Bronze ingestion](docs/phase3_ingestion.md)
- [Phase 4 – Silver (PySpark → PostgreSQL)](docs/phase4_silver.md)
- [Phase 5 – Gold (dbt star schema)](docs/phase5_gold.md)
- [Phase 6 – Data quality, observability, recovery (runbook)](docs/phase6_quality_observability.md)
- [Project status](PROJECT_STATUS.md)

## Data and licences

Observation data © iNaturalist contributors, under the licence each record carries (mostly CC BY-NC, CC BY, CC0; `null` = all rights reserved). This project stores media metadata and URLs only, never media files, and only openly licensed photos reach the Gold layer.
