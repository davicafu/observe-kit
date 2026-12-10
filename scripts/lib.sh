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
