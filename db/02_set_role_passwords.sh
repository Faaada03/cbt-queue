#!/bin/sh
(
set -eu

API_PASS="${PG_API_PASSWORD:-$POSTGRES_PASSWORD}"
WORKER_PASS="${PG_WORKER_PASSWORD:-$POSTGRES_PASSWORD}"

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "${POSTGRES_DB:-cbt}" \
  -v api_pass="$API_PASS" \
  -v worker_pass="$WORKER_PASS" <<'EOSQL'
SELECT format('ALTER ROLE role_api WITH PASSWORD %L', :'api_pass') \gexec
SELECT format('ALTER ROLE role_worker WITH PASSWORD %L', :'worker_pass') \gexec
EOSQL
)
