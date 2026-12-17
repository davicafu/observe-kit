#!/usr/bin/env bash
# Usage: scenario.sh mark-fails|handler-fails|slow-consumer|poison|broker-down|telemetry-loss|reset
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
		expect_anomalies "$e" "duplicate_publish"
		check "one notification (deduplicated)" eq "$(pg notifier "SELECT count(*) FROM notifications WHERE event_id = '$e'")" 1
	else
		expect_anomalies "$e" "duplicate_processing,duplicate_publish"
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
		expect_anomalies "$e" ""
		check "one notification" eq "$(pg notifier "SELECT count(*) FROM notifications WHERE event_id = '$e'")" 1
	else
		wait_for 150 "lifecycle settled" "failed_settled $e"
		expect_anomalies "$e" "unrecovered_failure"
		check "no notification: the event is lost" eq "$(pg notifier "SELECT count(*) FROM notifications WHERE event_id = '$e'")" 0
	fi
	;;
slow-consumer)
	# The slow fault holds each event 40 s, above the 30 s freshness threshold.
	fault notifier slow 1
	e=$(order scenario-slow-consumer)
	wait_for 60 "event $e consumed while slow was on" "consumed $e"
	fault notifier slow 0
	wait_for 180 "lifecycle settled" "settled $e"
	expect_anomalies "$e" "late"
	check "one notification" eq "$(notifications "$e")" 1
	;;
poison)
	# A message with a valid envelope and a payload that is not JSON, sent by a
	# producer that emits no checkpoints (hence missing_checkpoint).
	e=$(uuidgen | tr 'A-Z' 'a-z')
	printf 'event_id:%s,event_type:order.created,producer:scenario-poison\tnot json\n' "$e" |
		docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 \
			--topic order-events --property parse.headers=true >/dev/null
	pass "poison message $e sent"
	wait_for 150 "lifecycle settled" "broker_settled $e"
	if [ "$mode" = safe ]; then
		expect_anomalies "$e" "discarded,missing_checkpoint"
	else
		expect_anomalies "$e" "missing_checkpoint,unrecovered_failure"
	fi
	check "no notification" eq "$(notifications "$e")" 0
	;;
broker-down)
	docker compose stop kafka >/dev/null 2>&1
	pass "kafka stopped"
	e=$(order scenario-broker-down)
	wait_for 180 "stuck_in_outbox reported for $e while Kafka is down" "has_anomaly $e stuck_in_outbox"
	docker compose start kafka >/dev/null 2>&1
	pass "kafka started"
	# Waits on delivery, not on the healthcheck: on a loaded host the Kafka CLI
	# healthcheck can lag minutes behind a broker that already serves clients.
	wait_for 420 "event processed after recovery" "settled $e"
	# The audit consumer reconnects to Kafka on its own schedule, often after the
	# notifier; until it re-reads the topic the event looks lost_before_broker.
	wait_for 180 "audit consumer saw the event on the broker" \
		"eq \"\$(ch \"SELECT count() FROM audit.event_lifecycle WHERE event_id = '$e' AND broker_copies > 0\")\" 1"
	# Delivered with no loss, but long after the freshness threshold.
	expect_anomalies "$e" "late"
	check "one notification" eq "$(notifications "$e")" 1
	;;
telemetry-loss)
	# The collector stays down past the SDK's export retries, so the event is
	# delivered but its checkpoints are dropped. Outbox and broker still see it.
	docker compose stop otel-collector >/dev/null 2>&1
	pass "otel-collector stopped"
	e=$(order scenario-telemetry-loss)
	wait_for 60 "event $e reached the broker" \
		"eq \"\$(ch \"SELECT count() > 0 FROM audit.broker_messages FINAL WHERE event_id = '$e'\")\" 1"
	sleep 90
	docker compose start otel-collector >/dev/null 2>&1
	pass "otel-collector started"
	wait_for 180 "lifecycle settled" \
		"eq \"\$(ch \"SELECT count() FROM audit.event_lifecycle WHERE event_id = '$e' AND refreshed_at > first_broker_ts + INTERVAL 70 SECOND\")\" 1"
	check "no published checkpoint" eq "$(ch "SELECT max(published) FROM audit.event_lifecycle WHERE event_id = '$e'")" 0
	# lost_in_consumer may also fire, once a later event moves the group past
	# this offset: without checkpoints the consumer looks like it skipped it.
	check "anomalies include missing_checkpoint" has_anomaly "$e" missing_checkpoint
	check "one notification: only the telemetry was lost" eq "$(notifications "$e")" 1
	# Leave telemetry flowing for the next scenario: the collector takes a while
	# to be ready and the SDK exporters reconnect with backoff, dropping what
	# they emit meanwhile. Each attempt sends a fresh probe order.
	wait_for 300 "telemetry flows again" telemetry_flows
	;;
reset)
	docker compose start kafka >/dev/null 2>&1
	docker compose start otel-collector >/dev/null 2>&1
	fault orders mark_fail 0
	fault notifier handler_fail 0
	fault notifier slow 0
	pass "all faults off, kafka and otel-collector running"
	;;
*)
	fail "unknown scenario '$1' (use mark-fails, handler-fails, slow-consumer, poison, broker-down, telemetry-loss or reset)"
	;;
esac
echo "scenario $1 passed ($mode)"
