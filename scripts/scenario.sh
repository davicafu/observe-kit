#!/usr/bin/env bash
# Usage: scenario.sh mark-fails|handler-fails
# Injects one fault for ~2 s and checks the anomalies PRODUCT_SPEC.md §10
# expects for the notifier's current mode (NOTIFIER_MODE, default naive).
. "$(dirname "$0")/lib.sh"

mode=$(notifier_mode)
mode=${mode:-naive}
echo "scenario $1, notifier mode $mode"
sleep 2 # let in-flight events settle: a fault applies to every event it touches

case $1 in
mark-fails)
	fault orders mark_fail 1
	e=$(order scenario-mark-fails)
	sleep 2
	fault orders mark_fail 0
	pass "event $e published while mark_fail was on"
	wait_for 150 "lifecycle settled" "settled $e"
	check "broker holds more than one copy" test "$(ch "SELECT count() FROM audit.broker_messages FINAL WHERE event_id = '$e'")" -gt 1
	if [ "$mode" = safe ]; then
		check "anomalies: duplicate_publish only" eq "$(anomalies "$e")" "duplicate_publish"
		check "one notification (deduplicated)" eq "$(pg notifier "SELECT count(*) FROM notifications WHERE event_id = '$e'")" 1
	else
		check "anomalies: duplicate_processing, duplicate_publish" eq "$(anomalies "$e")" "duplicate_processing,duplicate_publish"
		check "more than one notification" test "$(pg notifier "SELECT count(*) FROM notifications WHERE event_id = '$e'")" -gt 1
	fi
	;;
handler-fails)
	fault notifier handler_fail 1
	e=$(order scenario-handler-fails)
	sleep 2
	fault notifier handler_fail 0
	pass "event $e consumed while handler_fail was on"
	if [ "$mode" = safe ]; then
		wait_for 150 "lifecycle settled" "settled $e"
		check "no anomaly: retried until processed" eq "$(anomalies "$e")" ""
		check "one notification" eq "$(pg notifier "SELECT count(*) FROM notifications WHERE event_id = '$e'")" 1
	else
		wait_for 150 "lifecycle settled" "failed_settled $e"
		check "anomalies: unrecovered_failure" eq "$(anomalies "$e")" "unrecovered_failure"
		check "no notification: the event is lost" eq "$(pg notifier "SELECT count(*) FROM notifications WHERE event_id = '$e'")" 0
	fi
	;;
*)
	fail "unknown scenario '$1' (use mark-fails or handler-fails)"
	;;
esac
echo "scenario $1 passed ($mode)"
