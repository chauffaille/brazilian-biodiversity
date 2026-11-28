#!/bin/sh
# Applies every sql/metadata, sql/silver and sql/gold *.sql file (all idempotent) as dw_owner.
# Also used by `make init` to re-apply on an existing volume.
set -eu
DB="${POSTGRES_DW_DB:-biodiversity_dw}"
for f in /sql/metadata/*.sql /sql/silver/*.sql /sql/gold/*.sql; do
  [ -f "$f" ] || continue
  echo "Applying $f"
  psql -v ON_ERROR_STOP=1 --username "${POSTGRES_USER:-postgres}" --dbname "$DB" \
       -v etl_user="${POSTGRES_ETL_USER:-etl_user}" -v dbt_user="${POSTGRES_DBT_USER:-dbt_user}" \
       -c "SET ROLE dw_owner" -f "$f"
done
echo "Metadata, Silver and Gold schemas applied."
