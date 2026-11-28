-- Phase 6: data quality results, task failures, deletion sweeps, pipeline-issue view. Idempotent.

-- ------------------------------------------------------------------ data quality
CREATE TABLE IF NOT EXISTS metadata.dq_runs (
    dq_run_id     uuid PRIMARY KEY,
    trigger       text        NOT NULL,            -- asset | schedule | manual | spark_premerge
    status        text        NOT NULL DEFAULT 'running'
                  CHECK (status IN ('running', 'passed', 'warned', 'failed', 'error')),
    gate_passed   boolean,                          -- false = an error-severity check failed -> Gold blocked
    checks        integer,
    errors        integer,
    warnings      integer,
    started_at    timestamptz NOT NULL DEFAULT now(),
    finished_at   timestamptz,
    airflow_run_id text,
    error_message text
);

ALTER TABLE metadata.data_quality_results
    ADD COLUMN IF NOT EXISTS dq_run_id        uuid REFERENCES metadata.dq_runs (dq_run_id),
    ADD COLUMN IF NOT EXISTS suite            text,
    ADD COLUMN IF NOT EXISTS expectation      text,
    ADD COLUMN IF NOT EXISTS severity         text,
    ADD COLUMN IF NOT EXISTS success          boolean,
    ADD COLUMN IF NOT EXISTS observed_value   text,
    ADD COLUMN IF NOT EXISTS bronze_file_path text;
ALTER TABLE metadata.data_quality_results DROP CONSTRAINT IF EXISTS data_quality_results_severity_check;
ALTER TABLE metadata.data_quality_results ADD CONSTRAINT data_quality_results_severity_check
    CHECK (severity IS NULL OR severity IN ('error', 'warn'));
CREATE INDEX IF NOT EXISTS ix_dq_results_run ON metadata.data_quality_results (dq_run_id);
CREATE INDEX IF NOT EXISTS ix_dq_results_checked ON metadata.data_quality_results (checked_at DESC);

-- row-level DQ findings reuse rejected_records; their run_id is a dq_run_id, not a processing run
ALTER TABLE metadata.rejected_records DROP CONSTRAINT IF EXISTS rejected_records_run_id_fkey;
ALTER TABLE metadata.rejected_records ADD COLUMN IF NOT EXISTS source text NOT NULL DEFAULT 'bronze_to_silver';

-- ------------------------------------------------------------------ Airflow task failures
CREATE TABLE IF NOT EXISTS metadata.task_failures (
    failure_id    bigserial PRIMARY KEY,
    dag_id        text NOT NULL,
    task_id       text NOT NULL,
    run_id        text,
    try_number    integer,
    max_tries     integer,
    exception     text,
    log_url       text,
    failed_at     timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_task_failures_failed_at ON metadata.task_failures (failed_at DESC);

-- ------------------------------------------------------------------ deletion sweeps
CREATE TABLE IF NOT EXISTS metadata.deletion_checks (
    run_id            uuid PRIMARY KEY,
    status            text NOT NULL DEFAULT 'running'
                      CHECK (status IN ('running', 'success', 'failed')),
    started_at        timestamptz NOT NULL DEFAULT now(),
    finished_at       timestamptz,
    max_requests      integer,
    requests_made     integer NOT NULL DEFAULT 0,
    ids_checked       integer NOT NULL DEFAULT 0,
    deleted_found     integer NOT NULL DEFAULT 0,
    restored          integer NOT NULL DEFAULT 0,
    batches_aborted   integer NOT NULL DEFAULT 0,
    error_message     text
);

-- ------------------------------------------------------------------ pipeline issues
-- Thresholds mirror the Airflow execution timeouts (ingestion 6 h, Silver 3 h, Gold 1 h,
-- deletion 1 h, DQ 30 min): a row still 'running' after that is stuck (killed process).
CREATE OR REPLACE VIEW metadata.v_pipeline_issues AS
SELECT 'stuck_run'::text AS issue, 'ingestion'::text AS layer, run_id::text AS ref,
       pipeline AS detail, started_at AS since, now() - started_at AS age
FROM metadata.pipeline_runs WHERE status = 'running' AND started_at < now() - interval '6 hours'
UNION ALL
SELECT 'stuck_run', 'silver', run_id::text, 'bronze_to_silver', started_at, now() - started_at
FROM metadata.processing_runs WHERE status = 'running' AND started_at < now() - interval '3 hours'
UNION ALL
SELECT 'stuck_run', 'gold', run_id::text, 'silver_to_gold', started_at, now() - started_at
FROM metadata.transformation_runs WHERE status = 'running' AND started_at < now() - interval '1 hour'
UNION ALL
SELECT 'stuck_run', 'deletion', run_id::text, 'deletion_sweep', started_at, now() - started_at
FROM metadata.deletion_checks WHERE status = 'running' AND started_at < now() - interval '1 hour'
UNION ALL
SELECT 'stuck_run', 'quality', dq_run_id::text, trigger, started_at, now() - started_at
FROM metadata.dq_runs WHERE status = 'running' AND started_at < now() - interval '30 minutes'
UNION ALL
SELECT 'pending_bronze_file', 'silver', file_path, entity, registered_at, now() - registered_at
FROM metadata.ingestion_files WHERE status = 'pending' AND registered_at < now() - interval '2 hours'
UNION ALL
SELECT 'incomplete_full_window', 'ingestion', scope_key, pipeline, updated_at, now() - updated_at
FROM metadata.ingestion_watermarks WHERE status = 'in_progress' AND updated_at < now() - interval '6 hours'
UNION ALL
SELECT 'failed_run_7d', 'ingestion', run_id::text, pipeline || ': ' || left(coalesce(error_message, ''), 200), started_at, now() - started_at
FROM metadata.pipeline_runs WHERE status = 'failed' AND started_at > now() - interval '7 days'
UNION ALL
SELECT 'failed_run_7d', 'silver', run_id::text, left(coalesce(error_message, ''), 200), started_at, now() - started_at
FROM metadata.processing_runs WHERE status = 'failed' AND started_at > now() - interval '7 days'
UNION ALL
SELECT 'failed_run_7d', 'gold', run_id::text, left(coalesce(error_message, ''), 200), started_at, now() - started_at
FROM metadata.transformation_runs WHERE status = 'failed' AND started_at > now() - interval '7 days'
UNION ALL
SELECT 'task_failure_7d', 'airflow', dag_id || '.' || task_id, left(coalesce(exception, ''), 200), failed_at, now() - failed_at
FROM metadata.task_failures WHERE failed_at > now() - interval '7 days'
UNION ALL
SELECT 'dq_gate_failed_7d', 'quality', dq_run_id::text, coalesce(error_message, 'error-severity check failed'), started_at, now() - started_at
FROM metadata.dq_runs WHERE gate_passed = false AND trigger <> 'test' AND started_at > now() - interval '7 days';

GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA metadata TO :"etl_user";
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA metadata TO :"etl_user";
GRANT SELECT ON ALL TABLES IN SCHEMA metadata TO :"dbt_user";

-- maintenance pipelines (deletion sweep) also log their API requests under a pipeline run
ALTER TABLE metadata.pipeline_runs DROP CONSTRAINT IF EXISTS pipeline_runs_mode_check;
ALTER TABLE metadata.pipeline_runs ADD CONSTRAINT pipeline_runs_mode_check
    CHECK (mode IN ('full', 'incremental', 'reference', 'maintenance'));

-- Deletions are NOT in Bronze, so they are kept here as the durable record: a Silver rebuild
-- from Bronze re-applies them (end of every merge) instead of resurrecting deleted observations.
CREATE TABLE IF NOT EXISTS metadata.deleted_observations (
    observation_id  bigint PRIMARY KEY,
    detected_at     timestamptz NOT NULL DEFAULT now(),
    run_id          uuid
);
GRANT SELECT, INSERT, UPDATE, DELETE ON metadata.deleted_observations TO :"etl_user";
GRANT SELECT ON metadata.deleted_observations TO :"dbt_user";
