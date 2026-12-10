#!/usr/bin/env bash
# End-to-end check of M1 on a running stack (make up). Takes about 2 min:
# it waits for the grace window to prove a clean event raises no anomaly.
. "$(dirname "$0")/lib.sh"

for s in postgres kafka clickhouse grafana orders notifier; do
	check "$s is healthy" eq "$(docker inspect -f '{{.State.Health.Status}}' "$(docker compose ps -q "$s")")" healthy
done

check "invalid order is rejected with 400" eq "$(curl -s -o /dev/null -w '%{http_code}' -XPOST localhost:18080/orders -d '{}')" 400
check "admin port is not reachable from the host" eq "$(curl -s -m 2 -o /dev/null -w '%{http_code}' localhost:8081/admin/faults || true)" 000

e=$(order smoke)
[ -n "$e" ] || fail "order created"
pass "order created: event $e"

# Checks re-run by wait_for; they read $e and $trace when evaluated.
broker_has_envelope() { eq "$(ch "SELECT count() FROM audit.broker_messages FINAL WHERE event_id = '$e' AND producer = 'orders' AND length(trace_id) = 32")" 1; }
checkpoints_share_trace() { eq "$(ch "SELECT toString(uniqExact(EventName)) || '/' || toString(uniqExact(TraceId)) FROM otel.otel_logs WHERE LogAttributes['messaging.message.id'] = '$e' AND EventName IN ('audit.event.committed', 'audit.event.published', 'audit.event.consumed', 'audit.event.processed')")" "4/1"; }
trace_spans_services() { eq "$(ch "SELECT arrayStringConcat(arraySort(groupUniqArray(SpanName)), ',') FROM otel.otel_traces WHERE TraceId = '$trace'")" "POST /orders,process order-events,send order-events"; }

wait_for 90 "broker message carries the envelope (event_id, producer, traceparent)" broker_has_envelope
wait_for 60 "checkpoints committed, published, consumed, processed share one trace" checkpoints_share_trace
trace=$(ch "SELECT any(TraceId) FROM otel.otel_logs WHERE LogAttributes['messaging.message.id'] = '$e'")
wait_for 60 "one trace spans POST /orders, send and process" trace_spans_services
check "notifier wrote one notification" eq "$(pg notifier "SELECT count(*) FROM notifications WHERE event_id = '$e'")" 1

wait_for 150 "lifecycle settled past the grace window" "settled $e"
check "a clean event raises no anomaly" eq "$(anomalies "$e")" ""

check "outbox is readable from ClickHouse" test "$(ch 'SELECT count() FROM audit.outbox_events')" -gt 0
# Denied commands exit non-zero by design, so their output is captured first:
# under pipefail, "cmd | grep" would fail even when grep matches.
output_has() { case "$1" in *"$2"*) return 0 ;; *) return 1 ;; esac; }

check "outbox password is hidden in SHOW CREATE" output_has "$(ch 'SHOW CREATE TABLE audit.outbox_events')" HIDDEN
check "refreshable view has no error" eq "$(ch "SELECT exception FROM system.view_refreshes WHERE view = 'event_lifecycle_mv'")" ""
check "clickhouse_reader cannot write the outbox" output_has \
	"$(docker compose exec -T postgres psql -U clickhouse_reader -d orders -c 'UPDATE outbox SET event_type = event_type WHERE false' 2>&1 || true)" "permission denied"
check "grafana user cannot read the Kafka engine table" output_has \
	"$(docker compose run --rm --no-deps -T --entrypoint sh clickhouse-init -c 'clickhouse-client --host clickhouse --user grafana --password "$CLICKHOUSE_READER_PASSWORD" -q "SELECT * FROM audit.kafka_order_events" </dev/null' 2>&1 || true)" "Code: 497"
check "grafana datasource is working" output_has \
	"$(docker compose exec -T grafana sh -c 'wget -qO- --header "Authorization: Basic $(printf admin:%s "$GF_SECURITY_ADMIN_PASSWORD" | base64)" http://127.0.0.1:3000/api/datasources/uid/clickhouse/health' 2>&1 || true)" '"status":"OK"'
check "anomalies dashboard is provisioned" curl -sf -o /dev/null localhost:3000/api/dashboards/uid/observe-kit-anomalies
check "event dashboard is provisioned" curl -sf -o /dev/null localhost:3000/api/dashboards/uid/observe-kit-event
check "RED dashboard is provisioned" curl -sf -o /dev/null localhost:3000/api/dashboards/uid/observe-kit-red
red_metrics() { output_has "$(docker compose exec -T prometheus wget -qO- "http://127.0.0.1:9090/api/v1/query?query=traces_span_metrics_calls_total%7Bspan_name%3D%22process%20order-events%22%7D" </dev/null)" '"span_name":"process order-events"'; }
wait_for 60 "Prometheus has span metrics for the consumer" red_metrics
check "three alert rules evaluate without errors" eq "$(docker compose exec -T grafana sh -c 'wget -qO- --header "Authorization: Basic $(printf admin:%s "$GF_SECURITY_ADMIN_PASSWORD" | base64)" http://127.0.0.1:3000/api/prometheus/grafana/api/v1/rules' </dev/null |
	grep -o '"health":"[a-z]*"' | sort | uniq -c | tr -s ' ')" ' 3 "health":"ok"'

echo "smoke passed"
