# Phase 3 – Bronze ingestion (iNaturalist → MinIO)

**Status:** done, **pending user validation** (2026-11-28).
**Docker VM:** still **5.75 GiB / 4 CPUs** (`docker info`, no `.wslconfig`), so the `.env` limits are unchanged.

## 1. What was built

| Path | Purpose |
|---|---|
| `src/ingestion/config.py` | `Settings` from env vars (`INAT_*`, `BBI_*`), validated (rate ≤ 60/min, `per_page` ≤ 200) |
| `src/ingestion/http_client.py` | `InatClient`: User-Agent, timeout, token-bucket limiter, daily budget, retries (exponential backoff + full jitter) on 429/5xx/timeouts/bad JSON, `Retry-After` (seconds or HTTP date), 403 result-window → `ResultWindowError`, other 401/403 or HTML → `BlockedError`, other 4xx → `ClientError` |
| `src/ingestion/pagination.py` | keyset paging `order_by=id&order=asc` + `id_above` (rejects `page`), stops on a short page using the per_page the API echoes back |
| `src/ingestion/bronze.py` | `BronzeWriter`: original body gzip-compressed, HEAD check + `If-None-Match: *`, object metadata (request url/params, run, page, record count, sha256, fetched_at, window) |
| `src/ingestion/metadata_repo.py` | `metadata` schema access (autocommit per write) |
| `src/ingestion/core.py` | `Run`: one run_id, one Bronze folder, one `pipeline_runs` row. Store order: object → `ingestion_files` row → checkpoint |
| `src/ingestion/observations.py` | full load (`created_d1/created_d2` daily windows + `id_above` checkpoint) and incremental (`updated_since` = watermark − overlap) |
| `src/ingestion/reference.py` | ids from observation pages in Bronze → `/places/{≤100}`, `/taxa/{≤30}` (pt-BR); each id once |
| `src/ingestion/runner.py`, `cli.py` | wiring from env; `python -m ingestion.cli full / incremental / reference` |
| `airflow/dags/dag_ingest_observations.py` | `@hourly` (env `INGEST_OBSERVATIONS_SCHEDULE`) incremental; manual `mode=full` with params; `max_active_runs=1`, 2 retries with exponential backoff, 6 h task timeout, 8 h run timeout |
| `airflow/dags/dag_ingest_reference_data.py` | `@daily` (env `INGEST_REFERENCE_SCHEDULE`), params `entities`, `max_requests` |
| `sql/metadata/002_ingestion_tables.sql` | `pipeline_runs`, `ingestion_files`, `ingestion_watermarks`, `reference_ids`; `api_requests` re-pointed; the empty Phase 2 preview tables (`etl_runs`, `bronze_files`, `watermarks`) are dropped |
| `tests/` | 35 unit tests with fakes for HTTP, S3 and the metadata repo |

Compose changes: `./src` and `./tests` are mounted into the Airflow containers, plus `PYTHONPATH=/opt/airflow/src` and the `BBI_*` / `INAT_*` / `INGEST_*` env vars. `pytest==9.2.0` was added to the Airflow image. Spark master `spark.worker.timeout` was raised to 180 s (see §6).

## 2. Rules implemented

- **Bronze key:** `s3://bronze/inaturalist/<entity>/year=YYYY/month=MM/day=DD/run_id=<uuid>/page_0001.json.gz`. The date is the run's UTC start date. The body is the unchanged response bytes, gzip only (`mtime=0`). `sha256-raw` is computed on the original bytes.
- **No overwrite:** a HEAD check first, then `PUT` with `If-None-Match: *`. Verified against the real MinIO: a raw conditional PUT on an existing key returned **412 PreconditionFailed**, `BronzeWriter` raised `ObjectExistsError`, and the ETag stayed unchanged. Re-extraction always gets a new run_id, so it gets new keys.
- **Full load:** each day is one window (`created_d1=YYYY-MM-DDT00:00:00+00:00`, `created_d2=…T23:59:59+00:00`; `window_days` is configurable). Scope key `place=…|quality=…|created=d1..d2`.
  - After every stored and registered page, `ingestion_watermarks.last_id` moves to that page's max id (`in_progress`). The last page sets `complete`.
  - Complete windows are skipped unless `force=true`. In-progress windows resume from `last_id`.
  - `max_pages` stops early and the next run resumes.
- **Incremental:** `updated_since = watermark − overlap_hours` (default 2 h). With no watermark yet, `run start − initial_lookback_hours` (24 h) is used instead.
  - The run start is captured before the first request.
  - The new watermark (= run start) is written only after every page is stored and registered.
  - A failed run leaves the watermark alone.
  - Default quality grade = any, so downgrades from research grade are captured.
- **Budget and rate:**
  - Every HTTP attempt (retries included) consumes the daily budget (default 9,000; seeded from today's `metadata.api_requests` rows) and is logged there.
  - The limiter defaults to 50 req/min and cannot be set above 60.
- **Failures:** an `IngestionError` marks the run `failed` (with checkpoints kept), and the DAG task raises so Airflow retries. A blocked/403 error stops the run immediately.

## 3. Unit tests (real output)

`.\scripts\dev.ps1 test` → `python -m pytest -q /opt/airflow/tests` inside the Airflow image:

```
...................................                                      [100%]
35 passed in 6.67s
```

Covered:
- **Rate limiting:** token-bucket spacing (60/min = 1 s), and a rate above 60 is rejected.
- **Retries:**
  - 5xx retry and budget accounting;
  - 429 with `Retry-After: 7`, and 429 with backoff in [15, 45] s then [15, 75] s;
  - `Retry-After` as an HTTP date;
  - timeout retry, retries exhausted, invalid JSON retried.
- **Errors:**
  - result-window 403 not retried;
  - Cloudflare HTML 403 / HTML 200 → blocked;
  - 404 → client error;
  - budget exhausted before any request.
- **HTTP details:** body kept byte for byte, every attempt logged.
- **Pagination:** `id_above` sequence and no `page`; exact multiple ends on an empty page; echoed per_page (500 asked → 200 served); resume and `max_pages`; `page` param rejected.
- **Bronze:** key layout; gzip round-trip and ASCII metadata; no-overwrite; conditional-PUT race.
- **Full load:** files and checkpoint; rerun skipped with 0 calls; `force` → new keys; resume from checkpoint without re-extraction; failure keeps the checkpoint.
- **Incremental:** watermark rules; failure does not move the watermark.
- **Reference data:** `collect_ids`; reference fetch-once with `not_found` handling.

## 4. Real run (2026-11-28, small)

Before running, the window was sized with `per_page=0`: research-grade created 2026-11-24 = **1,782**, 2026-11-25 = **1,441**.

DAG runs (all `success`). `dag_ingest_observations` was unpaused for the test, so its `@hourly` schedule also fired one incremental run:

| Airflow run | Pipeline | Started (UTC) | Duration | Pages | Records | Stored (gz) | Requests | Notes |
|---|---|---|---|---|---|---|---|---|
| `scheduled__2026-11-28T01:00` | observations_incremental | 01:15:24 | 197.5 s | 66 | 13,115 | 37.8 MiB | 66 | first run: since = start − 24 h − 2 h |
| `full_2026-11-24_25` | observations_full | 01:18:44 | 46.6 s | 17 | **3,223** (= 1,782 + 1,441) | 9.9 MiB | 17 | 2 windows → `complete` |
| `full_rerun_2026-11-24_25` | observations_full | 01:21:00 | **1.0 s** | **0** | 0 | 0 | **0** | both windows skipped: idempotent, nothing overwritten |
| `incremental_manual_2` | observations_incremental | 01:21:06 | 30.0 s | 11 | 2,029 | 5.1 MiB | 11 | `previous_watermark` 01:15:24 → `updated_since` **23:15:24** (−2 h). New watermark 01:21:06 |
| `scheduled__2026-11-28T00:00` (reference) | reference_places / reference_taxa | 01:21:47 / 01:22:16 | 29.7 s / 312.2 s | 23 / 234 | 2,233 / 6,996 | 7.6 / 23.4 MiB | 23 / 234 | scanned observation files registered up to 01:21:11 |
| `reference_capped_150` | reference_places / reference_taxa | 01:27:33 | 1.7 s / 2.0 s | 1 / 1 | 4 / 14 | – | 1 / 1 | only the ids from the 10 files registered after the first scan; everything else skipped |

Watermarks after the runs:

```
observations_full        | place=6878|quality=research|created=2026-11-24T00:00:00+00:00..2026-11-24T23:59:59+00:00 | complete | last_id 416802049
observations_full        | place=6878|quality=research|created=2026-11-25T00:00:00+00:00..2026-11-25T23:59:59+00:00 | complete | last_id 416970840
observations_incremental | place=6878|quality=any                                                                   | complete | 2026-11-28 01:21:06+00
reference_scan           | observation_files                                                                        | complete | 2026-11-28 01:27:30+00
```

Bronze (`mc du`): **353 objects, 84 MiB**. observations 94 objects / 53 MiB, places 24 / 7.6 MiB, taxa 235 / 24 MiB. That matches the **353 rows** in `metadata.ingestion_files`, all `status = pending` for Silver.

| Entity | Raw MiB | Stored MiB | gzip ratio |
|---|---|---|---|
| observations (full) | 213.5 | 9.9 | 21.5× |
| observations (incremental) | 863.3 | 42.9 | 20.1× |
| places | 22.2 | 7.6 | 2.9× |
| taxa | 312.6 | 23.5 | 13.3× |

- **Request totals:** 353 requests (plus 3 manual `per_page=0` sizing calls), with **0 non-200 responses and 0 retries**.
- **Latency:** average 1,227 ms, p50 919 ms, max 4,472 ms.
- **Volume:** 1.41 GB downloaded (decompressed bodies).
- **Rate:** 29 req/min on average. It is latency-bound and stays below the 50/min limiter.
- **Reference ids:** 2,237 places and 7,010 taxa, all fetched, 0 `not_found`.

**Integrity:** 25 random objects were re-read from MinIO and gunzipped. sha256 and record count matched `ingestion_files` in 25 of 25. Example object metadata (`mc stat`):

```
X-Amz-Meta-Request-Params: {"created_d1": "2026-11-24T00:00:00+00:00", "created_d2": "2026-11-24T23:59:59+00:00", "locale": "pt-BR", "order": "asc", "order_by": "id", "per_page": 200, "place_id": 6878, "preferred_place_id": 6878, "quality_grade": "research"}
X-Amz-Meta-Record-Count  : 200
X-Amz-Meta-Sha256-Raw    : 45cab4192fbf967a6c7ef0ec3c2c3c68e711781bdd3424cc2433f54e9e1f7339
X-Amz-Meta-Bytes-Raw     : 14349343
Content-Type             : application/gzip
```

After the test, **both ingestion DAGs were paused again**, so no API traffic runs until you unpause them.

## 5. Sizing derived from the run

- **Research-grade observations are heavy:** about **66 KB raw per observation** (≈ 3.1 KB gzip), versus about 57 KB raw / 2.9 KB gzip in the all-grade incremental load. The Phase 1 sample of the newest observations was 21–32 KB, because those had not been identified yet.
- **Default historical load** (research grade, created 2024-11-28 … 2026-11-27): **1,104,620 observations** (measured with one `per_page=0` call). That is ≈ 5,530 requests ≈ 0.6 day of the 9k budget (about 4 h at the observed ~25 req/min), ≈ 3.4 GB gzip in Bronze (≈ 70 GB raw).
- **Incremental, all grades:** about 13k observations per 26 h ≈ 60 requests and ≈ 35 MiB gz per day of new updates. Run hourly with a 2 h overlap, each run covers about 3 h, so it costs about 3× that: ≈ 150–200 requests/day. Lower the overlap or the frequency if that matters.
- **Taxa are the expensive reference entity:** 30 ids per call, ≈ 1.3 MB raw each. Run the reference DAG with `max_requests` when budget matters.

## 6. Limitations / notes

- **Duplicates in Bronze are expected.** The same observation shows up in the full and incremental loads, in overlap windows, and around window boundaries (`created_d2` is inclusive). A crash between "registered" and "checkpoint" also re-fetches one page under a new run_id. Silver dedupes by observation id and `updated_at`.
- **Incremental has no mid-run checkpoint.** A failed run repeats from the same `updated_since`, which is safe but costs requests.
- **Taxon ancestors** are not fetched as separate records. Their compact form is embedded in every `/taxa` result (`ancestors`).
- **`total_results` moves during paging** (first page said 13,102, the run stored 13,115). Completeness is decided by the short last page, not by the total.
- **The budget is per process start plus DB count.** Two concurrent processes (e.g. both DAGs running at once) each check against the DB count at start, so they can overshoot the budget by the size of one run.
- **Spark incident during this phase.** While ingestion ran, the Spark master dropped the worker after a missed 60 s heartbeat. Afterwards the Spark UIs refused connections from the host (they still worked inside the container) until the Spark containers were restarted. Fix: restart, plus `spark.worker.timeout=180`. The smoke test is back to **26/26**. The root cause is most likely CPU starvation on the 4-vCPU VM; it is not proven.
- **Deletion sweep** is still deferred to Phase 6. **Terms pages** are still to be read by the user.

## 7. How to run

```powershell
.\scripts\dev.ps1 test                                                    # unit tests
docker compose exec airflow-scheduler airflow dags trigger dag_ingest_observations `
  -c '{"mode": "full", "start_date": "2026-11-24", "end_date": "2026-11-25"}'
docker compose exec airflow-scheduler airflow dags unpause dag_ingest_observations   # starts @hourly incremental
docker compose exec airflow-scheduler python -m ingestion.cli reference --max-requests 50
```

The default full load (research grade, last 2 years) is triggered with `{"mode": "full"}` alone (start = today − 730 days, end = yesterday). Use `max_pages` to spread it over several runs.
