-- Phase 5: schemas used by dbt besides `gold`. Idempotent; run as dw_owner.
--   gold_stg        staging + intermediate dbt views (internal, NOT visible to powerbi_ro)
--   gold_snapshots  dbt snapshots (SCD2 history tables, internal)
CREATE SCHEMA IF NOT EXISTS gold_stg AUTHORIZATION dw_owner;
CREATE SCHEMA IF NOT EXISTS gold_snapshots AUTHORIZATION dw_owner;
GRANT USAGE, CREATE ON SCHEMA gold_stg, gold_snapshots TO :"dbt_user";
REVOKE ALL ON SCHEMA gold_stg, gold_snapshots FROM PUBLIC;

-- dbt snapshots and incremental merges create temporary tables (PUBLIC has no rights here)
SELECT format('GRANT TEMPORARY ON DATABASE %I TO %I', current_database(), :'dbt_user') \gexec
