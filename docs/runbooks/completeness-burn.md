# Runbook: Completeness SLO burn

Alert `Completeness SLO burn` fires when a consumer group spends its completeness error budget more than 14.4 times too fast in **both** burn windows (`slo_long_window_seconds` and `slo_short_window_seconds`, 1 h and 5 min by default).

- SLI: events that reach `processed` or `discarded` / events committed, leaving out events still in the grace window (PRODUCT_SPEC.md §9).
- Objective: `completeness_objective_permille` (999 = 99.9 %).
- Data: `SELECT * FROM audit.slo` in ClickHouse.

## What it means

Events are being lost for this group: failed and never retried, skipped, or not reaching the broker. A burn of 14.4 empties a 30-day budget in about 2 days.

## Steps

1. Find which anomalies explain it: on the anomalies dashboard, filter `severity = error`. The usual causes are `unrecovered_failure`, `lost_in_consumer`, `stuck_in_outbox` and `lost_before_broker`.
2. Follow [delivery-anomalies](delivery-anomalies.md) for each rule found.
3. If there is no matching anomaly, the events may still be in flight: check consumer lag and whether `notifier` is running.

## Verify

The alert clears when the short window recovers. Replay the lost events (each anomaly lists its `event_id`), then confirm completeness in `audit.slo` returns to the objective.
