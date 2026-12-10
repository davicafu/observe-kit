# Shared helpers for smoke.sh and scenario.sh. Bash 3.2 compatible (macOS).
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

ch() { docker compose exec -T clickhouse sh -c 'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" -q "$1"' _ "$1"; }
pg() { docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d "$1" -Atc "$2"' _ "$1" "$2"; }
fault() { docker compose exec -T "$1" wget -qO- --header 'Content-Type: application/json' --post-data "{\"$2\":$3}" http://localhost:8081/admin/faults >/dev/null; }
# order <customer> prints the event_id of a new order.
order() { curl -sf -XPOST localhost:18080/orders -H 'Content-Type: application/json' -d "{\"customer_id\":\"$1\",\"amount_cents\":500}" | sed -E 's/.*"event_id":"([^"]+)".*/\1/'; }

pass() { printf 'ok    %s\n' "$*"; }
fail() { printf 'FAIL  %s\n' "$*" >&2; exit 1; }
check() { local d=$1; shift; if "$@"; then pass "$d"; else fail "$d"; fi; }
# wait_for <seconds> <description> <check> evaluates the check string every 3 s.
# It is a string, not a command: "$(...)" in a command would expand only once.
wait_for() {
	local t=$1 d=$2 c=$3
	local end=$((SECONDS + t))
	until eval "$c"; do
		[ "$SECONDS" -lt "$end" ] || fail "$d (timed out after ${t}s)"
		sleep 3
	done
	pass "$d"
}
eq() { [ "$1" = "$2" ]; }

notifier_mode() { docker inspect -f '{{range .Config.Env}}{{println .}}{{end}}' "$(docker compose ps -q notifier)" | sed -n 's/^NOTIFIER_MODE=//p'; }
# anomalies <event_id> prints the sorted rule names reported for the event.
anomalies() { ch "SELECT arrayStringConcat(arraySort(groupUniqArray(rule)), ',') FROM audit.anomalies WHERE event_id = '$1'"; }
# settled <event_id>: processed, and the lifecycle was refreshed after the
# 60 s grace window, so every rule has had its chance to fire.
settled() { eq "$(ch "SELECT count() FROM audit.event_lifecycle WHERE event_id = '$1' AND processed >= 1 AND refreshed_at > committed_at + INTERVAL 70 SECOND")" 1; }
failed_settled() { eq "$(ch "SELECT count() FROM audit.event_lifecycle WHERE event_id = '$1' AND failed >= 1 AND refreshed_at > last_failed_at + INTERVAL 70 SECOND")" 1; }
# broker_settled <event_id>: consumed, and the lifecycle was refreshed past the
# grace window after the message reached the broker (for events with no outbox row).
broker_settled() { eq "$(ch "SELECT count() FROM audit.event_lifecycle WHERE event_id = '$1' AND consumed >= 1 AND refreshed_at > first_broker_ts + INTERVAL 70 SECOND")" 1; }
# consumed <event_id>: the consumer has read the event.
consumed() { eq "$(ch "SELECT count() > 0 FROM otel.otel_logs WHERE EventName = 'audit.event.consumed' AND LogAttributes['messaging.message.id'] = '$1'")" 1; }
# expect_anomalies <event_id> <sorted,rules> checks the exact set and shows
# what was found on failure ("" means none).
expect_anomalies() {
	local got
	got=$(anomalies "$1")
	if [ "$got" = "$2" ]; then pass "anomalies: ${2:-none}"; else fail "anomalies: want '${2}', got '${got}'"; fi
}
# has_anomaly <event_id> <rule>
has_anomaly() { case ",$(anomalies "$1")," in *",$2,"*) return 0 ;; *) return 1 ;; esac; }
# telemetry_flows: a fresh order's processed checkpoint reaches ClickHouse within 20 s.
telemetry_flows() {
	local p i
	p=$(order scenario-telemetry-probe)
	for i in 1 2 3 4 5 6 7; do
		eq "$(ch "SELECT count() > 0 FROM otel.otel_logs WHERE EventName = 'audit.event.processed' AND LogAttributes['messaging.message.id'] = '$p'")" 1 && return 0
		sleep 3
	done
	return 1
}
notifications() { pg notifier "SELECT count(*) FROM notifications WHERE event_id = '$1'"; }
