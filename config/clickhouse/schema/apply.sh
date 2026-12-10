#!/bin/sh
# Applies audit.sql, filling in the read-only Postgres password. It waits for
# otel.otel_logs, which the collector creates on startup, because the lifecycle
# view reads it.
set -eu
ch() { clickhouse-client --host clickhouse --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" "$@"; }

i=0
until [ "$(ch -q 'EXISTS TABLE otel.otel_logs')" = "1" ]; do
	i=$((i + 1))
	[ "$i" -le 60 ] || { echo "otel.otel_logs not found after 120 s" >&2; exit 1; }
	sleep 2
done
# These characters would break the SQL literal or the awk replacement.
case "$CLICKHOUSE_READER_PASSWORD" in *"'"* | *\\* | *"&"*) echo "CLICKHOUSE_READER_PASSWORD must not contain ', \\ or &" >&2; exit 1 ;; esac
# awk reads the password from the environment, so it never appears in argv.
awk '{ gsub(/__CLICKHOUSE_READER_PASSWORD__/, ENVIRON["CLICKHOUSE_READER_PASSWORD"]); print }' /schema/audit.sql | ch --multiquery
echo "audit schema applied"
