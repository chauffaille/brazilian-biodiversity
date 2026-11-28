-- Phase 3: ingestion control tables.
-- Replaces the Phase 2 preview tables etl_runs / bronze_files / watermarks (dropped only when
-- empty) with pipeline_runs / ingestion_files / ingestion_watermarks, and adds
-- reference_ids for reference-data deduplication. Idempotent: safe to re-apply.

CREATE TABLE IF NOT EXISTS metadata.pipeline_runs (
    run_id          uuid PRIMARY KEY,
    pipeline        text        NOT NULL,      -- observations_full | observations_incremental | reference_places | reference_taxa
    entity          text        NOT NULL,      -- observations | places | taxa
    mode            text        NOT NULL CHECK (mode IN ('full', 'incremental', 'reference')),
    status          text        NOT NULL DEFAULT 'running'
                    CHECK (status IN ('running', 'success', 'failed', 'skipped')),
    params          jsonb       NOT NULL DEFAULT '{}'::jsonb,
    airflow_dag_id  text,
    airflow_run_id  text,
    started_at      timestamptz NOT NULL DEFAULT now(),
    finished_at     timestamptz,
    pages_written   integer     NOT NULL DEFAULT 0,
    records_written bigint      NOT NULL DEFAULT 0,
    bytes_written   bigint      NOT NULL DEFAULT 0,
    requests_made   integer     NOT NULL DEFAULT 0,
    error_message   text
);
CREATE INDEX IF NOT EXISTS ix_pipeline_runs_pipeline_started
    ON metadata.pipeline_runs (pipeline, started_at DESC);

CREATE TABLE IF NOT EXISTS metadata.ingestion_files (
    file_path       text PRIMARY KEY,          -- s3://bronze/inaturalist/<entity>/year=/month=/day=/run_id=/page_0001.json.gz
    entity          text        NOT NULL,
    run_id          uuid        NOT NULL REFERENCES metadata.pipeline_runs (run_id),
    page            integer     NOT NULL CHECK (page > 0),
    window_key      text,                      -- e.g. created 2026-11-20..2026-11-21, or updated_since=...
    request_url     text        NOT NULL,
    request_params  jsonb       NOT NULL,
    http_status     smallint    NOT NULL,
    record_count    integer     NOT NULL,
    total_results   bigint,
    min_id          bigint,
    max_id          bigint,
    bytes_raw       bigint      NOT NULL,      -- original response body
    bytes_stored    bigint      NOT NULL,      -- gzip object size
    sha256_raw      char(64)    NOT NULL,      -- checksum of the original (uncompressed) body
    fetched_at      timestamptz NOT NULL,
    registered_at   timestamptz NOT NULL DEFAULT now(),
    status          text        NOT NULL DEFAULT 'pending'
                    CHECK (status IN ('pending', 'loaded', 'failed', 'ignored')),  -- Silver load status
    silver_loaded_at timestamptz,
    UNIQUE (run_id, page)
);
CREATE INDEX IF NOT EXISTS ix_ingestion_files_entity_status
    ON metadata.ingestion_files (entity, status, fetched_at);

CREATE TABLE IF NOT EXISTS metadata.ingestion_watermarks (
    pipeline        text        NOT NULL,
    scope_key       text        NOT NULL,      -- full: window; incremental: place/quality scope
    watermark_ts    timestamptz,               -- incremental: next updated_since base (run start of last success)
    last_id         bigint,                    -- full: id_above checkpoint inside the window
    status          text        NOT NULL DEFAULT 'in_progress'
                    CHECK (status IN ('in_progress', 'complete')),
    run_id          uuid REFERENCES metadata.pipeline_runs (run_id),
    updated_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (pipeline, scope_key)
);

-- ids already requested from /places/{ids} or /taxa/{ids}
CREATE TABLE IF NOT EXISTS metadata.reference_ids (
    entity          text        NOT NULL CHECK (entity IN ('places', 'taxa')),
    id              bigint      NOT NULL,
    status          text        NOT NULL CHECK (status IN ('fetched', 'not_found')),
    run_id          uuid REFERENCES metadata.pipeline_runs (run_id),
    file_path       text,
    fetched_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (entity, id)
);

-- api_requests: point it at pipeline_runs (was etl_runs) and add the pipeline name
ALTER TABLE metadata.api_requests DROP CONSTRAINT IF EXISTS api_requests_run_id_fkey;
ALTER TABLE metadata.api_requests ADD COLUMN IF NOT EXISTS error text;
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'api_requests_pipeline_run_fkey') THEN
        ALTER TABLE metadata.api_requests
            ADD CONSTRAINT api_requests_pipeline_run_fkey
            FOREIGN KEY (run_id) REFERENCES metadata.pipeline_runs (run_id);
    END IF;
END $$;

ALTER TABLE metadata.data_quality_results DROP CONSTRAINT IF EXISTS data_quality_results_run_id_fkey;

-- Drop the Phase 2 preview tables, only if they hold no data.
DO $$
DECLARE t text; n bigint;
BEGIN
    FOREACH t IN ARRAY ARRAY['bronze_files', 'watermarks', 'etl_runs'] LOOP
        IF to_regclass('metadata.' || t) IS NOT NULL THEN
            EXECUTE format('SELECT count(*) FROM metadata.%I', t) INTO n;
            IF n = 0 THEN
                EXECUTE format('DROP TABLE metadata.%I', t);
            ELSE
                RAISE NOTICE 'metadata.% has % rows, not dropped', t, n;
            END IF;
        END IF;
    END LOOP;
END $$;

GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA metadata TO :"etl_user";
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA metadata TO :"etl_user";
GRANT SELECT ON ALL TABLES IN SCHEMA metadata TO :"dbt_user";
