#!/bin/sh
# Runs once, on the first start of an empty data volume (docker-entrypoint-initdb.d).
# Creates the Airflow metadata DB, the analytic DW, the schemas and one role per service.
set -eu

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres \
  -v airflow_db="$POSTGRES_AIRFLOW_DB" -v airflow_user="$POSTGRES_AIRFLOW_USER" \
  -v airflow_pw="$POSTGRES_AIRFLOW_PASSWORD" \
  -v dw_db="$POSTGRES_DW_DB" \
  -v etl_user="$POSTGRES_ETL_USER" -v etl_pw="$POSTGRES_ETL_PASSWORD" \
  -v dbt_user="$POSTGRES_DBT_USER" -v dbt_pw="$POSTGRES_DBT_PASSWORD" \
  -v bi_user="$POSTGRES_POWERBI_USER" -v bi_pw="$POSTGRES_POWERBI_PASSWORD" <<'SQL'
-- Roles --------------------------------------------------------------------
CREATE ROLE dw_owner NOLOGIN;
CREATE ROLE :"airflow_user" LOGIN PASSWORD :'airflow_pw';
CREATE ROLE :"etl_user"     LOGIN PASSWORD :'etl_pw';
CREATE ROLE :"dbt_user"     LOGIN PASSWORD :'dbt_pw';
CREATE ROLE :"bi_user"      LOGIN PASSWORD :'bi_pw';

-- Databases ----------------------------------------------------------------
CREATE DATABASE :"airflow_db" OWNER :"airflow_user";
REVOKE ALL ON DATABASE :"airflow_db" FROM PUBLIC;
GRANT CONNECT ON DATABASE :"airflow_db" TO :"airflow_user";

CREATE DATABASE :"dw_db" OWNER dw_owner;
REVOKE ALL ON DATABASE :"dw_db" FROM PUBLIC;
GRANT CONNECT ON DATABASE :"dw_db" TO :"etl_user", :"dbt_user", :"bi_user";
GRANT TEMPORARY ON DATABASE :"dw_db" TO :"etl_user", :"dbt_user";
SQL

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DW_DB" \
  -v etl_user="$POSTGRES_ETL_USER" -v dbt_user="$POSTGRES_DBT_USER" \
  -v bi_user="$POSTGRES_POWERBI_USER" <<'SQL'
REVOKE ALL ON SCHEMA public FROM PUBLIC;

CREATE SCHEMA metadata AUTHORIZATION dw_owner;
CREATE SCHEMA staging  AUTHORIZATION dw_owner;
CREATE SCHEMA silver   AUTHORIZATION dw_owner;
CREATE SCHEMA gold     AUTHORIZATION dw_owner;

-- etl_user: ingestion (Python/Spark) -> metadata, staging, silver ---------------
GRANT USAGE, CREATE ON SCHEMA metadata, staging, silver TO :"etl_user";
-- dbt_user: reads staging/silver/metadata, builds gold ------------------------
GRANT USAGE ON SCHEMA metadata, staging, silver TO :"dbt_user";
GRANT USAGE, CREATE ON SCHEMA gold TO :"dbt_user";
-- powerbi_ro: read-only on gold ---------------------------------------------
GRANT USAGE ON SCHEMA gold TO :"bi_user";

-- Default privileges for objects created later by each writer
ALTER DEFAULT PRIVILEGES FOR ROLE dw_owner IN SCHEMA metadata
  GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO :"etl_user";
ALTER DEFAULT PRIVILEGES FOR ROLE dw_owner IN SCHEMA metadata
  GRANT USAGE, SELECT ON SEQUENCES TO :"etl_user";
ALTER DEFAULT PRIVILEGES FOR ROLE dw_owner IN SCHEMA metadata
  GRANT SELECT ON TABLES TO :"dbt_user";
ALTER DEFAULT PRIVILEGES FOR ROLE :"etl_user" IN SCHEMA staging, silver
  GRANT SELECT ON TABLES TO :"dbt_user";
ALTER DEFAULT PRIVILEGES FOR ROLE :"dbt_user" IN SCHEMA gold
  GRANT SELECT ON TABLES TO :"bi_user";
SQL

echo "Databases, schemas and roles created."
