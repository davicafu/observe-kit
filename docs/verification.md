# Verification: steady load

PRODUCT_SPEC.md §13 requires that 30 minutes of steady load with no faults produce zero anomalies. `make load` checks it: it places orders at a constant rate, waits for the last one to settle, and fails unless every order was processed and no anomaly was raised in the window. Details and the full history are in [`features/m2-anomalies-slos.md`](features/m2-anomalies-slos.md) (L7, L8).

All runs are on a Colima VM with 2 vCPUs and 4 GB.

## Result

| Run | Rate | Notifier | Orders | Processed | Anomalies | Verdict |
|---|---|---|---|---|---|---|
| 2026-12-11 | 2/s requested | naive | — | — | 106 `missing_checkpoint`, plus `late` and `duplicate_processing` | RED: the VM saturated and the collector dropped telemetry |
| 2026-12-16 | 1.4/s | naive | 2586 | 2584 | 20 `late`, 1 `lost_in_consumer` | RED, all true positives (VM CPU stalls) |
| 2026-12-17 | 0.9/s (`R=1`) | safe | 1670 | 1670 | 0 | GREEN |

```text
$ make load R=1
steady load: 1800s at 1/s, notifier mode safe
ok    1670 orders placed at 0.9/s, none rejected (0 errors)
ok    last order settled
ok    every order processed (1670 of 1670)
ok    zero anomalies
```

Between the first two runs, the Kafka healthcheck, five unused ClickHouse system logs and 1 s collector flushes were keeping the VM saturated at idle; they were fixed (Kafka idle CPU 187 % → 19 %, VM idle 39 % → 75 %). The 2026-12-16 anomalies were real: events processed more than 30 s after commit during a CPU stall, and one event lost because naive mode commits the offset before processing (D2). observe-kit reported what happened; the limit is the VM, not a false positive.

## Grafana, after the green run

Services (RED), last 40 minutes: a flat ~0.9 req/s on all three spans for 30 minutes, no errors, p95 under 250 ms.

![Services dashboard: rate steady at about 0.9 req/s from 08:34 to 09:04 local time on POST /orders, send order-events and process order-events; error rate flat at 0; p95 duration between 25 and 250 ms.](media/verification/load-safe-red.png)

Anomalies: both burn rates 0.0. The table ignores the time picker (it lists the 72 h audit window), and its newest row is from 2026-12-16 23:02 UTC, before the run started: nothing was raised during it. The 24 h completeness and freshness tiles are still red from the earlier runs and fault scenarios in that window.

![Anomalies dashboard: completeness and freshness burn at 0.0; 24 h tiles at 71 % from earlier runs; the newest anomaly listed is from the previous day.](media/verification/load-safe-anomalies.png)

Alert rules: all four rules Normal.

![Grafana alert rules list: Delivery anomalies, Completeness SLO burn, Freshness SLO burn and Broker observer stalled, all Normal.](media/verification/load-safe-alert-rules.png)

For comparison, the anomalies dashboard during the first red run:

![Anomalies dashboard during the first red run: late anomalies at 30-40 s and a duplicate_processing error, freshness burn 0.8.](media/verification/load-red-anomalies.png)
