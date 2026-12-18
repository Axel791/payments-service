#!/bin/sh
set -eu

# The bootstrap superuser is never passed to API or worker.
export DB_USER="$(cat /run/secrets/DB_USER)"
export DB_PASSWORD="$(cat /run/secrets/DB_PASSWORD)"
psql -X --set=ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<'SQL'
\getenv role DB_USER
\getenv password DB_PASSWORD
CREATE ROLE :"role" LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD :'password';
GRANT USAGE, CREATE ON SCHEMA public TO :"role";
SQL
