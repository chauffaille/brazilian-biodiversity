-- Phase 4: Bronze -> Silver processing control tables. Idempotent.

CREATE TABLE IF NOT EXISTS metadata.processing_runs (
    run_id            uuid PRIMARY KEY,
    pipeline          text        NOT NULL DEFAULT 'bronze_to_silver',
    status            text        NOT NULL DEFAULT 'running'
                      CHECK (status IN ('running', 'success', 'failed')),
    params            jsonb       NOT NULL DEFAULT '{}'::jsonb,
    airflow_dag_id    text,
    airflow_run_id    text,
    started_at        timestamptz NOT NULL DEFAULT now(),
    finished_at       timestamptz,
    files_processed   integer     NOT NULL DEFAULT 0,
    records_read      bigint      NOT NULL DEFAULT 0,
    rows_staged       bigint      NOT NULL DEFAULT 0,
    rows_inserted     bigint      NOT NULL DEFAULT 0,
    rows_updated      bigint      NOT NULL DEFAULT 0,
    rows_skipped      bigint      NOT NULL DEFAULT 0,
    rows_deleted      bigint      NOT NULL DEFAULT 0,
    rows_rejected     bigint      NOT NULL DEFAULT 0,
    stubs_created     bigint      NOT NULL DEFAULT 0,
    error_message     text
);

-- one row per (run, Silver table)
CREATE TABLE IF NOT EXISTS metadata.processing_run_tables (
    run_id        uuid NOT NULL REFERENCES metadata.processing_runs (run_id),
    table_name    text NOT NULL,
    staged        bigint NOT NULL DEFAULT 0,
    inserted      bigint NOT NULL DEFAULT 0,
    updated       bigint NOT NULL DEFAULT 0,
    skipped       bigint NOT NULL DEFAULT 0,
    deleted       bigint NOT NULL DEFAULT 0,
    stubs         bigint NOT NULL DEFAULT 0,
    PRIMARY KEY (run_id, table_name)
);

CREATE TABLE IF NOT EXISTS metadata.rejected_records (
    rejected_id   bigserial PRIMARY KEY,
    run_id        uuid NOT NULL REFERENCES metadata.processing_runs (run_id),
    entity        text NOT NULL,
    file_path     text NOT NULL,                -- Bronze object the record came from
    record_id     text,
    severity      text NOT NULL CHECK (severity IN ('reject', 'warning')),
    reason        text NOT NULL,
    raw_excerpt   text,
    created_at    timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_rejected_run ON metadata.rejected_records (run_id);

CREATE TABLE IF NOT EXISTS metadata.schema_drift (
    drift_id      bigserial PRIMARY KEY,
    run_id        uuid NOT NULL REFERENCES metadata.processing_runs (run_id),
    entity        text NOT NULL,
    field_path    text NOT NULL,
    drift_type    text NOT NULL CHECK (drift_type IN ('unexpected', 'missing')),
    file_count    integer,
    sample_file   text,
    detected_at   timestamptz NOT NULL DEFAULT now()
);

ALTER TABLE metadata.ingestion_files ADD COLUMN IF NOT EXISTS processing_run_id uuid;
ALTER TABLE metadata.ingestion_files DROP CONSTRAINT IF EXISTS ingestion_files_status_check;
ALTER TABLE metadata.ingestion_files ADD CONSTRAINT ingestion_files_status_check
    CHECK (status IN ('pending', 'loaded', 'failed', 'ignored'));

GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA metadata TO :"etl_user";
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA metadata TO :"etl_user";
GRANT SELECT ON ALL TABLES IN SCHEMA metadata TO :"dbt_user";
