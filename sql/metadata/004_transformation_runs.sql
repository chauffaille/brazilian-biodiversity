-- Phase 5: control table for dbt runs (written by dag_silver_to_gold). Idempotent.
CREATE TABLE IF NOT EXISTS metadata.transformation_runs (
    run_id          uuid PRIMARY KEY,
    pipeline        text        NOT NULL DEFAULT 'silver_to_gold',
    status          text        NOT NULL DEFAULT 'running'
                    CHECK (status IN ('running', 'success', 'failed')),
    airflow_dag_id  text,
    airflow_run_id  text,
    started_at      timestamptz NOT NULL DEFAULT now(),
    finished_at     timestamptz,
    dbt_command     text,
    models_ok       integer,
    models_error    integer,
    tests_pass      integer,
    tests_warn      integer,
    tests_fail      integer,
    snapshots_ok    integer,
    rows_affected   bigint,
    elapsed_s       numeric(10,1),
    error_message   text
);
CREATE INDEX IF NOT EXISTS ix_transformation_runs_started ON metadata.transformation_runs (started_at DESC);
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA metadata TO :"etl_user";
GRANT SELECT ON ALL TABLES IN SCHEMA metadata TO :"dbt_user";
