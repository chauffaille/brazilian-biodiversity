-- metadata schema: request log and data-quality results.
-- (Run / file / watermark tables live in 002_ingestion_tables.sql since Phase 3.)
-- Idempotent: safe to re-apply.

CREATE TABLE IF NOT EXISTS metadata.api_requests (
    request_id    bigserial PRIMARY KEY,
    run_id        uuid,                                 -- FK to pipeline_runs added in 002
    url           text        NOT NULL,
    status_code   smallint,
    elapsed_ms    integer,
    bytes         bigint,
    retry_count   smallint    NOT NULL DEFAULT 0,
    requested_at  timestamptz NOT NULL DEFAULT now()
);
-- feeds the daily request budget (< 10,000 req/day)
CREATE INDEX IF NOT EXISTS ix_api_requests_requested_at ON metadata.api_requests (requested_at);

CREATE TABLE IF NOT EXISTS metadata.data_quality_results (
    dq_result_id  bigserial PRIMARY KEY,
    run_id        uuid,
    check_name    text        NOT NULL,
    table_name    text        NOT NULL,
    status        text        NOT NULL CHECK (status IN ('pass', 'warn', 'fail')),
    failed_rows   bigint,
    details       text,
    checked_at    timestamptz NOT NULL DEFAULT now()
);

-- Re-grant on existing tables (default privileges only cover tables created later).
-- :etl_user / :dbt_user are psql variables passed by infrastructure/postgres/init/10_metadata_tables.sh
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA metadata TO :"etl_user";
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA metadata TO :"etl_user";
GRANT SELECT ON ALL TABLES IN SCHEMA metadata TO :"dbt_user";
