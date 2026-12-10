#!/bin/sh
# Creates one database per reference service and a read-only role that
# ClickHouse uses to read the orders outbox (PRODUCT_SPEC.md §7.3).
# Runs once, on the first start of an empty data volume.
set -eu

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres <<SQL
CREATE DATABASE orders;
CREATE DATABASE notifier;
CREATE ROLE clickhouse_reader LOGIN PASSWORD '${CLICKHOUSE_READER_PASSWORD}';
SQL

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname orders <<SQL
GRANT CONNECT ON DATABASE orders TO clickhouse_reader;
GRANT USAGE ON SCHEMA public TO clickhouse_reader;
-- Tables are created later by the orders service; grant read access to them up front.
ALTER DEFAULT PRIVILEGES FOR ROLE "$POSTGRES_USER" IN SCHEMA public GRANT SELECT ON TABLES TO clickhouse_reader;
SQL
