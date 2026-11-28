# Phase 2 – Local infrastructure (Docker Compose)

**Status:** done, **pending user validation** (2026-11-28).
**Host measured:** Windows 10, 11.9 GB RAM, 4 logical CPUs; Docker Desktop 29.4.3 / Compose v5.1.3, Docker VM = **5.75 GiB, 4 CPUs**.
The original target ("32 GB machine, < 10–12 GB") did not match this host, so every limit is sized for the 5.75 GiB VM and lives in `.env`. Raise them on a bigger machine.

## 1. Services

| Service | Image (pinned) | Role | Host port | Mem limit | CPUs |
|---|---|---|---|---|---|
| `postgres` | `postgres:17.12-alpine` | Airflow metadata DB `airflow` + analytic DB `biodiversity_dw` | 5433 | 512m | 1.0 |
| `minio` | `bbi-minio:RELEASE.2025-10-15T17-29-55Z` (built from source) | Bronze object store | 9000 (API), 9001 (console) | 384m | 0.5 |
| `minio-init` | same | one-shot: `bronze` bucket, ETL user + bucket policy | – | 128m | – |
| `airflow-init` | `bbi-airflow:3.3.2` | one-shot: DB migrate, admin user | – | 1g | – |
| `airflow-apiserver` | `bbi-airflow:3.3.2` | UI + REST API + Execution API | 8080 | 896m | 1.0 |
| `airflow-scheduler` | `bbi-airflow:3.3.2` | scheduler + LocalExecutor task runner + Spark driver + dbt | – | 1280m | 1.5 |
| `airflow-dag-processor` | `bbi-airflow:3.3.2` | DAG parsing (separate process in Airflow 3) | – | 768m | 0.5 |
| `spark-master` | `bbi-spark:4.1.4` | Spark standalone master | 8081 (UI) | 384m | 0.5 |
| `spark-worker` | `bbi-spark:4.1.4` | 1 worker, 2 cores, 640 MB for executors | 8082 (UI) | 1024m | 2.0 |

Sum of the long-running limits: **5.25 GiB**. They are caps, not reservations. Measured use is in §5.
All services share the `bbi-network` bridge network and have health checks. Named volumes: `postgres-data`, `minio-data`, `airflow-logs`.

## 2. Versions and why

| Component | Version | Why |
|---|---|---|
| PostgreSQL | 17.12 (alpine) | Mature major version supported by Airflow 3.3 (13–17). Alpine keeps the image small. |
| Airflow | 3.3.2, Python 3.12 | Latest patch of the previous minor. 3.4.0 had just come out on 2026-11 and was not chosen. Installed with the official `constraints-3.3.2/constraints-3.12.txt`. Built-in postgres 7.0.2, amazon 9.36.0 (S3 → MinIO) and fab 3.9.0 providers. |
| Executor | LocalExecutor | One machine: no Redis/Celery, which saves about 1 GB. |
| Auth | FAB auth manager | Username/password login. Admin user from `.env`. |
| Spark | 4.1.4 (Java 17, Scala 2.13) | Stable 4.x patch line. The cluster image is built from `python:3.12-slim-bookworm` + the PySpark distribution, so **executors and driver run the same Python minor (3.12) and Spark version**. The `apache/spark` images ship Python 3.10, which breaks PySpark UDFs from a 3.12 driver. Bitnami Spark images are no longer published. |
| Spark ↔ Airflow | `spark-submit` (client mode) from the Airflow image via BashOperator | Simplest working option. The Airflow Spark provider is **not** installed: in the 3.3.2 constraints it brings `pyspark-client` 4.2.0, which installs the same `pyspark` package as the full distribution needed for `spark-submit`. |
| dbt | dbt-core 1.12.7 + dbt-postgres 1.11.0 | Separate venv `/opt/dbt-venv` inside the Airflow image, so its dependencies cannot clash with Airflow's. Airflow calls `$DBT_BIN`. |
| MinIO | server `RELEASE.2025-10-15T17-29-55Z`, mc `RELEASE.2025-08-13T08-35-41Z` | **Built from the official AGPL-3.0 source** (user's choice, option A). The community images are gone: `minio/minio` and `minio/mc` on Docker Hub return "access denied", and `quay.io/minio/*` has no manifests. `github.com/minio/minio` is archived, and these are its last release tags. Multi-stage build on `golang:1.24-bookworm`, runtime on `debian:bookworm-slim`. |

## 3. PostgreSQL layout and roles

Created by `infrastructure/postgres/init/00_databases_and_roles.sh` (first start of an empty volume) and `10_metadata_tables.sh` (applies `sql/metadata/*.sql`, idempotent, re-run by `make init`).

| Database | Schemas | Owner |
|---|---|---|
| `airflow` | public | `airflow` |
| `biodiversity_dw` | `metadata`, `staging`, `silver`, `gold` | `dw_owner` (NOLOGIN) |

| Role | Login | Rights |
|---|---|---|
| `postgres` | yes | superuser, admin only |
| `airflow` | yes | `airflow` DB only |
| `etl_user` | yes | USAGE+CREATE on `metadata`, `staging`, `silver`; DML on metadata tables. No access to `gold` |
| `dbt_user` | yes | reads `metadata`, `staging`, `silver` (default privileges on etl_user's tables); USAGE+CREATE on `gold` |
| `powerbi_ro` | yes | **read-only on `gold`** (default privileges on dbt_user's tables). No other schema, no `airflow` DB |

`PUBLIC` has no CONNECT on either database and no rights on `public`.
Metadata tables: `etl_runs`, `watermarks`, `bronze_files`, `api_requests`, `data_quality_results` (`sql/metadata/001_metadata_tables.sql`).

## 4. Airflow wiring

- Connections come from environment variables (JSON form):
  - `biodiversity_dw` (postgres, as `etl_user`)
  - `minio_s3` (aws, endpoint `http://minio:9000`, as the bucket-scoped `etl_bronze` MinIO user)
- `SPARK_MASTER_URL=spark://spark-master:7077`. The scheduler container has `hostname: airflow-scheduler` so executors can reach the driver.
- The dbt profile (`dbt/profiles.yml`) reads `DBT_*` environment variables and holds no secrets.
- Mounts: `airflow/dags`, `airflow/plugins`, `spark/jobs`, `dbt`. Logs go to a named volume (Windows bind mounts are slow).

## 5. Test results (2026-11-28, real output)

`python scripts/smoke_test.py` (or `make smoke-test` / `.\scripts\dev.ps1 smoke-test`):

```
[PASS] container airflow-apiserver healthy -> running/healthy
[PASS] container airflow-dag-processor healthy -> running/healthy
[PASS] container airflow-scheduler healthy -> running/healthy
[PASS] container minio healthy -> running/healthy
[PASS] container postgres healthy -> running/healthy
[PASS] container spark-master healthy -> running/healthy
[PASS] container spark-worker healthy -> running/healthy
[PASS] one-shot airflow-init exited 0 -> exited exit=0
[PASS] one-shot minio-init exited 0 -> exited exit=0
[PASS] postgres databases airflow + biodiversity_dw -> airflow,biodiversity_dw,postgres
[PASS] postgres DW schemas -> gold,metadata,silver,staging
[PASS] postgres metadata tables = 5 -> 5
[PASS] etl_user can write silver + metadata
[PASS] dbt_user reads silver, writes gold
[PASS] powerbi_ro can read gold -> 1
[PASS] powerbi_ro denied on silver
[PASS] powerbi_ro cannot create in gold -> ERROR:  permission denied for schema gold
[PASS] powerbi_ro cannot connect to airflow DB -> FATAL:  permission denied for database "airflow"
[PASS] minio /minio/health/live -> HTTP 200
[PASS] minio etl user put/get/delete in bronze -> buckets_visible ['bronze']
[PASS] airflow /api/v2/monitor/health -> {"metadatabase": "healthy", "scheduler": "healthy", "triggerer": null, "dag_processor": "healthy"}
[PASS] airflow no DAG import errors -> []
[PASS] airflow DAG smoke_test_connections (dags test)
[PASS] spark master ALIVE with >=1 worker -> status=ALIVE workers=1 cores=2 memory=640MB
[PASS] spark-submit from Airflow to cluster -> SMOKE driver python/spark = ('3.12.14', '4.1.4') | SMOKE executors python/spark = [('3.12.16', '4.1.4')] | SMOKE sum(1..1e6) = 500000500000 | SMOKE spark OK
[PASS] dbt debug (postgres adapter) -> - installed: 1.12.7
26/26 checks passed in 54s
```

A real scheduler run also passed: `airflow dags trigger smoke_test_connections` → run `manual__2026-11-28T00:16:13` reached `success` through the LocalExecutor.

Two problems the first run caught, both fixed at the root:
1. The smoke DAG looked for schemas in `information_schema.schemata`. That view only lists schemas the current role can use, and `etl_user` has no rights on `gold` by design, so `gold` looked missing. The DAG now checks `pg_namespace`.
2. `dbt debug` does not accept `--target-path`. The smoke test no longer passes it.

The init scripts are idempotent: re-applying `10_metadata_tables.sh` gives "already exists, skipping", and re-running `minio-init` succeeds.

## 6. Measured memory (`docker stats`)

| Container | Idle | During the Spark smoke job (peak sample) | Limit |
|---|---|---|---|
| airflow-scheduler | 651 MiB | **1.03 GiB** | 1.25 GiB |
| airflow-apiserver | 303 MiB | 304 MiB | 896 MiB |
| airflow-dag-processor | 248 MiB | 248 MiB | 768 MiB |
| spark-master | 225 MiB | 226 MiB | 384 MiB |
| spark-worker | 193 MiB | 381 MiB | 1 GiB |
| minio | 95 MiB | 94 MiB | 384 MiB |
| postgres | 82 MiB | 82 MiB | 512 MiB |
| **Total (bbi stack)** | **≈ 1.80 GiB** | **≈ 2.37 GiB** | 5.25 GiB |

Images on disk: `bbi-airflow` 4.95 GB, `bbi-spark` 1.47 GB, `bbi-minio` 327 MB.

## 7. Limitations / notes

- **Scheduler headroom.** The Spark driver runs inside the scheduler container and reached 1.03 of 1.25 GiB during the trivial job. Real Phase 3 jobs need `AIRFLOW_SCHEDULER_MEM_LIMIT` raised to about 2 GiB, which means giving the Docker VM more memory (Docker Desktop → Resources, or `.wslconfig`). PySpark apps cannot use cluster deploy mode on a standalone cluster, so the driver cannot move to the worker.
- **No triggerer.** It is left out to save memory, and nothing deferrable is used. Add it if a deferrable operator is ever needed.
- **MinIO is frozen.** It comes from an archived upstream and gets no new security fixes. It is acceptable for a local, non-exposed portfolio stack. If that matters later, revisit (e.g. SeaweedFS or Garage, both S3-compatible).
- **Large Airflow image** (4.95 GB) because of Java 17 + full PySpark + dbt.
- **Airflow UI** at http://localhost:8080 (admin user and password are in `.env`). MinIO console at http://localhost:9001. Spark UI at http://localhost:8081.
- **`make` is not installed** on this Windows host. `scripts\dev.ps1` exposes the same targets.
- **Port choice.** Postgres is published on **5433** because another container (`meu-postgres`) on this machine already uses the usual port.
- **Init scripts run once.** Postgres init scripts only run on an empty volume. Role or password changes later need `make down-volumes` (this deletes data) or a manual `ALTER ROLE`.

## 8. Run it

```powershell
Copy-Item .env.example .env   # then replace every change_me
.\scripts\dev.ps1 up          # build + start + wait for health checks
.\scripts\dev.ps1 smoke-test
.\scripts\dev.ps1 stats
.\scripts\dev.ps1 down
```
