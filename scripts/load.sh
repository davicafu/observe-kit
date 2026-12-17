#!/usr/bin/env bash
# Usage: load.sh [seconds] [orders per second]   (default 1800 s at 2/s)
# Steady load with no faults must produce zero anomalies (PRODUCT_SPEC.md §8.3):
# places orders at a constant rate, waits until the last one settles, then
# checks every order was processed and that no anomaly was raised in the window.
. "$(dirname "$0")/lib.sh"

duration=${1:-1800}
rate=${2:-2}
interval=$(awk "BEGIN { print 1 / $rate }")

mode=$(notifier_mode)
echo "steady load: ${duration}s at ${rate}/s, notifier mode ${mode:-naive}"

start=$(date +%s)
end=$((start + duration))
sent=0 errors=0 last=
while [ "$(date +%s)" -lt "$end" ]; do
	if e=$(order load) && [ -n "$e" ]; then
		sent=$((sent + 1)) last=$e
	else
		errors=$((errors + 1))
	fi
	[ $((sent % 600)) -ne 0 ] || [ "$sent" -eq 0 ] || echo "  $sent orders placed"
	sleep "$interval"
done
stop=$(date +%s)
# The sleep does not subtract the request time, so the real rate is a bit lower.
check "$sent orders placed at $(awk "BEGIN { printf \"%.1f\", $sent / ($stop - $start) }")/s, none rejected ($errors errors)" eq "$errors" 0

wait_for 300 "last order settled" "settled $last"
window="event_at BETWEEN toDateTime($start) AND toDateTime($stop)"
processed=$(ch "SELECT count() FROM audit.event_lifecycle WHERE committed_at BETWEEN toDateTime($start) AND toDateTime($stop) AND processed >= 1")
check "every order processed ($processed of $sent)" eq "$processed" "$sent"
found=$(ch "SELECT count() FROM audit.anomalies WHERE $window")
[ "$found" = 0 ] || ch "SELECT rule, severity, count() FROM audit.anomalies WHERE $window GROUP BY rule, severity FORMAT PrettyCompact" >&2
check "zero anomalies" eq "$found" 0
