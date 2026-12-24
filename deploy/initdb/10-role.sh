#!/bin/sh
# First boot of an empty volume: create the two roles the service runs with (docs/security.md, D65). The schema
# is not applied here: the migrate service of the compose file (`notifyd migrate`) applies it, as the owner, and
# records what it applied, which the service checks as it starts.
#
# The owner makes and drops partitions. The application role serves: it reads and writes what the owner creates,
# by the owner's default privileges, and owns nothing, so it cannot switch row-level security off. Neither may
# be a superuser or a BYPASSRLS role: tenant isolation is row-level security the schema enforces, and a role
# that skips it holds none of it, so notifyd refuses to start as one.
set -eu

OWNER="${NOTIFY_OWNER_ROLE:-notify_owner}"
OWNER_PASSWORD="${NOTIFY_OWNER_PASSWORD:-owner}"
APP="${NOTIFY_APP_ROLE:-notify_app}"
APP_PASSWORD="${NOTIFY_APP_PASSWORD:-app}"
psql() { command psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" "$@"; }

psql -c "CREATE ROLE $OWNER LOGIN PASSWORD '$OWNER_PASSWORD' NOSUPERUSER NOBYPASSRLS"
psql -c "CREATE ROLE $APP LOGIN PASSWORD '$APP_PASSWORD' NOSUPERUSER NOBYPASSRLS"
psql -c "GRANT USAGE, CREATE ON SCHEMA public TO $OWNER"
psql -c "GRANT USAGE ON SCHEMA public TO $APP"
psql -c "ALTER DEFAULT PRIVILEGES FOR ROLE $OWNER IN SCHEMA public GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO $APP"
# What the service's startup preflight asks of the role it serves as (docs/operations.md): a transaction left
# open must not pin vacuum for ever, one runaway statement must not hold its snapshot, and the role must see
# other sessions' transactions for the age it reports to cover more than its own.
for role in "$OWNER" "$APP"; do
    psql -c "ALTER ROLE $role SET idle_in_transaction_session_timeout = '60s'"
    psql -c "ALTER ROLE $role SET statement_timeout = '120s'"
done
psql -c "GRANT pg_read_all_stats TO $APP"
