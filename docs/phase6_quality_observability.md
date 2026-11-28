# Phase 6 – Data quality, observability and failure recovery

**Status:** done, **pending user validation** (2026-11-28).

## 1. What was built

| Path | Purpose |
|---|---|
| `src/quality/checks.py`, `src/quality/run.py` | 14 Great Expectations checks on Silver/metadata with severities; results → `metadata.data_quality_results` / `dq_runs`, row-level findings → `metadata.rejected_records` |
| `src/loading/merge.py` (`check_staging_duplicates`) | pre-merge gate: duplicate PKs in a batch's staging rows (17 tables) → recorded, batch aborted |
| `src/ingestion/deletions.py`, `ops.cli deletion-sweep` | budget-aware id-only deletion sweep → `silver.observations.is_deleted_in_source` + `metadata.deleted_observations` |
| `src/ops/recovery.py`, `ops.cli close-stuck`, `ops.cli issues` | stuck-run detector / closer (+ staging leftovers), issue listing |
| `src/common/logs.py`, `src/common/db.py` | structured JSON logs (`BBI_LOG_FORMAT=json`) for every job; shared DB connection |
| `airflow/plugins/bbi_callbacks.py` | `on_failure_callback` on every pipeline DAG → `metadata.task_failures` |
| `airflow/dags/dag_data_quality.py` | Asset-triggered after Silver: `close_stuck_runs` → `gx_checks` (gate) |
| `airflow/dags/dag_deletion_sweep.py` | weekly (`DELETION_SWEEP_SCHEDULE`), `max_requests` param, emits the Silver asset |
| `sql/metadata/005_quality_observability.sql` | `dq_runs`, extended `data_quality_results`, `task_failures`, `deletion_checks`, `deleted_observations`, view `v_pipeline_issues` |
| `sql/silver/002_deletion_tracking.sql` | `deleted_detected_at`, `deletion_checked_at` + indexes |
| dbt | facts drop deleted observations (post-hook); new views `mon_pipeline_issues`, `mon_data_quality`, `mon_task_failures`, `mon_deletion_checks` |
| `tests/test_phase6.py` | 8 tests (sweep, guard, catalogue, JSON logs, stuck closer, pre-merge gate, failure callback) |

**GX:** Great Expectations **1.25.0** (GX Core 1.x), installed in its own venv `/opt/gx-venv` (`$GX_PYTHON`) with SQLAlchemy 2.1.9, pandas 3.1.1 and psycopg2-binary 2.9.13. A separate venv keeps GX's dependencies out of Airflow's constraint-pinned environment, as was done for dbt.
- It uses an ephemeral context with a SQL datasource: no GX file store and no JSON quarantine files.
- Usage telemetry (`GX_ANALYTICS_ENABLED=false`) and progress bars are switched off.

## 2. Data-quality design

**What is not repeated:** PKs (no duplicate ids), FKs (no orphans), NOT NULLs and coordinate ranges are PostgreSQL constraints; the Gold model is covered by 107 dbt tests. GX covers what those cannot enforce or measure:

| Check | Suite | Severity | Rule |
|---|---|---|---|
| observations_quality_grade_not_null | silver_observations | error | every observation has a grade (the CHECK allows NULL) |
| observations_quality_grade_in_set | silver_observations | error | research / needs_id / casual, recorded as a monitored metric |
| observations_coordinates_pair_complete | silver_observations | error | lat and lon both set or both NULL (row-level) |
| observations_volume_vs_bronze | silver_observations | error | 50 % × loaded Bronze records ≤ Silver rows ≤ loaded Bronze records |
| reject_ratio_last_24h | pipeline | error | rejected ≤ 1 % of records read in the last 24 h |
| staging_*_pk_unique (17) | staging_premerge | error | no duplicate PK in a batch's staging rows; checked by the Spark job before every merge |
| observations_coordinates_in_brazil | silver_observations | warn | public point inside a Brazil bbox incl. islands (row-level) |
| observations_observed_not_after_created | silver_observations | warn | observed_on ≤ created_at (UTC) + 1 day (row-level) |
| observations_observed_on_plausible | silver_observations | warn | observed_on ≥ 1900 (row-level) |
| identifications_not_before_observation | silver_identifications | warn | identification not > 1 day before the upload (row-level) |
| observations_freshness | silver_observations | warn | Silver written within 48 h (`DQ_FRESHNESS_HOURS`) |
| observations_no_volume_drop | silver_observations | warn | row count did not drop > 5 % since the last DQ run |
| bronze_backlog | pipeline | warn | no Bronze file pending > 2 h (`DQ_BACKLOG_HOURS`) |
| schema_drift_unexpected_7d / _missing_7d | pipeline | warn | summary of `metadata.schema_drift` |

**Severity rule.**
- **error** = Silver must not be published. `quality.run` exits 2, the `gx_checks` task fails, the `observations_validated` asset is not emitted, and **`dag_silver_to_gold` does not run**.
- **warn** = recorded only. Row-level findings go to `metadata.rejected_records` (`source='data_quality'`, Bronze file path, deduplicated across runs) and Gold runs.

Why: a single gate task with an exit code is easy to see (red task = Gold blocked) and easy to explain. Warnings are visible on the monitoring page without blocking anything.

**Chain:** `dag_bronze_to_silver` and `dag_deletion_sweep` emit `…/silver/observations` → `dag_data_quality` emits `…/silver/observations_validated` → `dag_silver_to_gold`.

## 3. Deletion sweep

- **Query:** `GET /observations?id=<≤200 ids>&only_id=true&per_page=200`. Ids are taken least-recently-checked first (`deletion_checked_at NULLS FIRST`), and `max_requests` caps the run (default 50 → 10,000 ids).
- **Missing ids** → `is_deleted_in_source = true`, `deleted_detected_at`, and a row in **`metadata.deleted_observations`**. Ids that reappear are restored.
- **Anomaly guard:** if more than 10 % of a batch is missing, nothing in that batch is marked.
- **Durable record:** deletions are not in Bronze, so the merge re-applies `metadata.deleted_observations` at the end of every batch. A Silver rebuild therefore keeps them (proven in §5).
- **Gold:** `stg_observations` filters deleted rows. The facts' post-hooks delete them from `fact_observations` and `fact_identifications`. The bridge, dims and aggregates are rebuilt.

**Real run (2026-11-28):**
- `--max-requests 90` → **81 requests** in 109 s, **16,171 ids checked (100 % of Silver)**, **2 deleted** (416727761 research, 417133314 needs_id), 0 batches aborted.
- Fetching each id directly returned `total_results: 0` for both.
- After the Gold run: `fact_observations` 16,169, `fact_identifications` 41,064, `bridge_observation_place` 179,489, and 0 rows left for the two ids.

## 4. Observability

- **Structured logs:** every BBI job writes one JSON object per line with `run_id` / `dq_run_id` and the stage. Example:
  `{"ts": "...", "level": "INFO", "logger": "quality.run", "msg": "check observations_freshness", "dq_run_id": "...", "severity": "warn", "success": true, "observed": "0"}`.
- **Run durations:** all run tables have `started_at` / `finished_at` (shown as `duration_s` in the `mon_*` views).
- **`metadata.v_pipeline_issues`** (and `gold.mon_pipeline_issues` for Power BI) lists:
  - `stuck_run` (still `running` past the pipeline timeout: ingestion 6 h, Silver 3 h, Gold 1 h, deletion 1 h, DQ 30 min);
  - `pending_bronze_file` (> 2 h);
  - `incomplete_full_window` (> 6 h);
  - `failed_run_7d`, `task_failure_7d`, `dq_gate_failed_7d`.
- **Failure callback:** every pipeline DAG has `on_failure_callback` → `metadata.task_failures` (DAG, task, run, try, exception, log URL). Tested, and it never raises.
- **SLA / timeouts:** Airflow 3 removed task SLAs, so every DAG has `execution_timeout` (and `dagrun_timeout` where long-running). The stuck-run thresholds use the same values, and `dag_data_quality` closes stuck rows before each gate.

## 5. Recovery: real tests (2026-11-28)

**A. Silver lost and the rebuild killed mid-batch → recovered from Bronze, 0 API calls.**
1. Baseline: per table count + md5 of all `record_hash` values (17 tables + deletion flags). `metadata.api_requests` = **434**.
2. `TRUNCATE` every Silver and staging table, and set all 353 Bronze files to `pending`.
3. Started the rebuild. Batch 1 (120 files) committed at 12:07:48.
4. **SIGKILL** of the Spark driver/JVM at 12:08:34, during batch 2. Result: batch 2 stuck `running`, 233 files `pending`, no staging leftovers, nothing half-written in Silver.
5. Reran the job: 2 batches, 233 files, 401,047 inserted, 8.5 min.
6. **Every Silver table identical to the baseline** (counts and md5), the 2 deletion flags re-applied from `metadata.deleted_observations`, and `api_requests` still **434**.

**C. Stuck `running` rows detected and closed.**
- The killed batch (`065f8ccb`) was closed by `ops.cli close-stuck` → `failed`, "closed by stuck-run detector: still running after 1 min". The threshold was overridden for the test; the default is 180 min.
- The killed ingestion run below (`6e3bfe3d`) was closed the same way.
- Both now appear as `failed_run_7d` in `mon_pipeline_issues`.

**B. Interrupted ingestion resumes from its checkpoint.**
1. Full load for 2026-11-23, research grade. The API reports **1,255**.
2. SIGKILL after 3 pages: run `running`, window `in_progress`, `last_id = 416547397`.
3. Closed the stuck run, then reran the same command. The first request used `id_above=416547397`.
4. **4 more pages, 655 records** (ids 416547558…416629877, no overlap), window `complete`.
5. **600 + 655 = 1,255** = the API count. 4 requests, nothing re-extracted.

**End-to-end through Airflow assets:**
- Manual `dag_bronze_to_silver` (7 new files) → asset-triggered `dag_data_quality` (gate passed, 2 warnings) → asset-triggered `dag_silver_to_gold` (success).
- Silver live observations **17,367** = Gold `fact_observations` **17,367**, 0 files pending.
- All DAGs were paused again afterwards.

## 6. Test results (real output)

| Suite | Result |
|---|---|
| Unit tests (`pytest`, one-off container) | **50 passed** in 122.6 s (35 Phase 3 + 7 Phase 4 + 8 Phase 6) |
| dbt (`run_dbt.py`: deps, seed, snapshot, run, test, source freshness) | 39 models, 2 snapshots, **106 pass, 1 warn** (5 observations dated 1899-11-29), 0 fail, 65.7 s |
| GX (`quality.run`) | 14 checks, gate passed, 2 warnings (`observed_on_plausible` 5 rows; `schema_drift_missing_7d` = `observation_sounds`), 0.6 s |
| GX gate test (`--inject-failing-check`) | status `failed`, `gate_passed = false`, **exit 2** |
| Smoke test | **27/27** |

Memory (`docker stats` every 2 s during dbt + GX + smoke): total peak **2.84 GiB** (scheduler 949 MiB, worker 496 MiB, dag-processor 433 MiB, postgres 394 MiB). The Airflow image is now 5.52 GB (+0.57 GB for the GX venv).

## 7. Runbook

| Symptom (where you see it) | What happened | Action |
|---|---|---|
| `mon_pipeline_issues`: `stuck_run` | a process was killed hard; its run row stayed `running` | Nothing usually: `dag_data_quality` closes it. Manual: `docker compose exec airflow-scheduler python -m ops.cli close-stuck`. Then rerun the DAG. |
| `pending_bronze_file` | Silver failed or is paused | `airflow dags trigger dag_bronze_to_silver`. Failed batches leave their files `pending` and rerun from Bronze, never from the API. |
| `incomplete_full_window` | a full load stopped (budget, kill, 403) | Rerun the same full-load trigger: it resumes from `last_id`. If the error was `BlockedError`, wait and check the API terms first. |
| Red `gx_checks` task / `dq_gate_failed_7d` | an error-severity check failed; Gold was not built | `select * from gold.mon_data_quality where not success`; row details in `metadata.rejected_records` (`source='data_quality'`, with the Bronze file). Fix the cause, then trigger `dag_data_quality`. |
| `failed_run_7d` silver with `StagingDuplicateError` | duplicate PKs reached staging (transform bug) | `metadata.data_quality_results` (suite `staging_premerge`) names the table. The batch rolled back. Fix the code and rerun. |
| `task_failure_7d` | any Airflow task failure | `gold.mon_task_failures` has the exception and log URL. |
| Silver lost or corrupted | – | `TRUNCATE` silver + staging, `update metadata.ingestion_files set status='pending'`, run `run_bronze_to_silver.sh` (≈ 12 min for 353 files), then `run_dbt.py`. Deletions are re-applied from `metadata.deleted_observations`. |
| Gold wrong | – | `airflow dags trigger dag_silver_to_gold -c '{"full_refresh": true}'` |
| API 429 / 5xx | rate limit or outage | The client retries with backoff (honours Retry-After). Watermarks only move after success, so the next run resumes. |

## 8. Limitations

- **The deletion sweep cannot tell "deleted" from "made private / hidden"**: both disappear from the public API. They are handled the same way (excluded from Gold).
- **The sweep costs about 1 request per 200 observations.** A full pass over the 1.1 M historical load is ≈ 5.5 k requests, so the default (50 per weekly run) covers it in about 2 years. Raise `max_requests` once the historical load is done.
- **`observations_volume_vs_bronze` is a ratio band**, because Bronze record counts include duplicates across full and incremental pages. It catches losses larger than 50 %, not small ones. Exact reconciliation would need the distinct ids per Bronze file.
- **The stuck-run detector is time-based.** A legitimately long run past its timeout would be closed (the Airflow timeout kills it at the same point anyway).
- **Gold-gate warnings are not pushed anywhere** (no e-mail/Slack). They appear in Power BI / SQL views only.
- During one dbt run right after the sweep's 16 k-row update, every model ran about 7× slower (462 s instead of 65 s). The next run was back to 62 s. The cause was not identified (no locks seen). The DAG processor uses most of its 0.5 CPU continuously.
- `dag_data_quality` must be unpaused for Gold to run automatically. Gold is now gated on the validated asset, not on Silver directly.
