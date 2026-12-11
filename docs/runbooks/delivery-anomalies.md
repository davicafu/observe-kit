# Runbook: Delivery anomalies

Alert `Delivery anomalies` fires once per rule when an event from the last long window (`slo_long_window_seconds`, 1 h by default) has an `error` or `warning` anomaly. Rules are defined in `config/clickhouse/schema/audit.sql` (`audit.anomalies`, PRODUCT_SPEC.md §8.2).

## First steps

1. Open the anomalies dashboard (http://localhost:3000/d/observe-kit-anomalies), filter by the rule in the alert, and click an `event_id`.
2. On the event page, read the lifecycle row (which sources saw the event and how many times), then the checkpoints and logs (the `reason` column holds the error), then the trace.
3. Check whether the event is still inside the grace window: rules wait `grace_seconds` (60 s) before judging an event, and the lifecycle is refreshed every 30 s.

## By rule

| Rule | Severity | What it means | Check | Usual fix |
|---|---|---|---|---|
| `stuck_in_outbox` | error | Committed, not published, past the grace window | Is Kafka up? `orders` logs: `relay batch stopped` | Restore the broker; the relay publishes the backlog on its own |
| `lost_before_broker` | error | Outbox row marked published, no broker copy | Is `Broker observer stalled` firing? Then the observer, not the producer, is at fault ([observer-stalled](observer-stalled.md)). Otherwise: was the row marked by hand or by a publisher bug that marks before the broker acks? | Fix the publisher to mark only after the ack; republish the event from the outbox |
| `lost_in_consumer` | error | The group read past the event and left no outcome | Consumer restarts or crashes; offset resets (`kafka-consumer-groups.sh --describe`) | Make the consumer commit only after processing; replay the event |
| `unrecovered_failure` | error | Failed, offset committed, never retried | `processing failed` logs; was `notifier` in `naive` mode? | Commit after success with retry (`safe` mode); replay the event |
| `duplicate_processing` | error | Processed more than once by one group | Broker copies (`duplicate_publish`), consumer mode | Deduplicate by `event_id` in the side-effect transaction (`safe` mode) |
| `late` | warning | Processed after `freshness_seconds` (30 s), or still retrying past it | Consumer lag, slow downstream, broker outage | Scale or unblock the consumer; see [freshness-burn](freshness-burn.md) |
| `out_of_order` | warning | For one key, a later offset was processed before an earlier one | Concurrent consumers or retries reordering a key | Process one key in one partition, sequentially |
| `missing_checkpoint` | warning | In the broker, but its producer emitted no `published` checkpoint | Was `otel-collector` down or restarting (`docker compose ps`, its logs)? Is the `producer` in the event instrumented? | Restore the collector; instrument the producer. Delivery is unaffected, so nothing to replay. A `lost_in_consumer` on the same event may be the consumer's lost checkpoints, not a real loss: check the side effect |
| `discarded` | warning | Dropped on purpose as a poison message | The `reason` on the `discarded` checkpoint | Fix the producer or the schema; replay if the data is needed |
| `unidentified` | error | Broker message with no `event_id` header | The `producer` in the detail | Make the producer follow the envelope contract (§6.1) |

## Verify the fix

Re-run the matching scenario (`make scenario-*`, README "Fault scenarios") and confirm the anomaly does not appear for the new event. The alert clears when no event in the last long window has the anomaly.
