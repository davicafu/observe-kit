# Runbook: Freshness SLO burn

Alert `Freshness SLO burn` fires when a consumer group spends its freshness error budget more than 14.4 times too fast in **both** burn windows (`slo_long_window_seconds` and `slo_short_window_seconds`, 1 h and 5 min by default).

- SLI: events processed within `freshness_seconds` (30 s) of `committed` / events committed, leaving out events still in the grace window (PRODUCT_SPEC.md §9).
- Objective: `freshness_objective_permille` (990 = 99 %).
- Data: `SELECT * FROM audit.slo` in ClickHouse.

## What it means

Events arrive, but late. Nothing is lost yet; if it continues, lost events usually follow (timeouts, retries giving up).

## Steps

1. On the anomalies dashboard, filter `severity = warning` and look at the `late` details: "processed N s after commit" (slow) or "still failing N s after commit" (retrying).
2. Open one event: compare the `committed`, `published` and `consumed` checkpoints to see where the time went.
   - Gap between `committed` and `published`: the producer cannot publish (broker down or slow). See `stuck_in_outbox` in [delivery-anomalies](delivery-anomalies.md).
   - Gap between `published` and `consumed`: consumer lag. Check that `notifier` is running and its group lag (`kafka-consumer-groups.sh --describe --group notifier`).
   - Gap between `consumed` and `processed`: the handler is slow or retrying; read its logs on the event page.
3. In the lab, check the faults: `make scenario-reset` turns off `slow`, `handler_fail` and `mark_fail`.

## Verify

The alert clears when the short window recovers. New events should show `processed` within 30 s of `committed`.
