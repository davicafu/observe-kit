# observe-kit

A local lab for **auditing event-driven microservices**. It verifies that every event a service commits is published, delivered and processed, and it detects the ones that were lost, duplicated, late or silently dropped. It also keeps an immutable audit trail of who did what, linked to traces.

Built on Kafka, OpenTelemetry, ClickHouse and Grafana.

![Detect, investigate, fix and verify: in naive mode a failed handler loses an event and observe-kit flags it as unrecovered_failure; one click shows its lifecycle, logs and trace; in safe mode the same fault is retried until processed and no anomaly is raised.](docs/media/walkthrough.gif)

> **Status:** milestones M1 (one event, end to end) and M2 (all anomalies, SLOs and alerts) run locally: the smoke test and every fault scenario pass. Next is M3, the audit trail. See [`PRODUCT_SPEC.md`](./PRODUCT_SPEC.md) for scope, decisions and acceptance criteria.

---

## Why

Event-driven systems promise delivery guarantees: at-least-once, transactional outbox, idempotent consumers. Almost nobody checks them continuously, and delivery bugs are silent. A lost message throws no error, fails no span and returns no 5xx. A trace shows you one request. It does not tell you that a message never got processed.

observe-kit makes those guarantees testable:

1. Every event carries a stable `event_id` and trace context across the queue.
2. Each service reports what it did with the event (committed, published, consumed, processed, failed, discarded).
3. ClickHouse **also** reads the outbox table and the Kafka topics directly, so reconciliation does not depend only on what services say about themselves.
4. Reconciliation flags anomalies: `duplicate_publish`, `lost_in_consumer`, `stuck_in_outbox`, `late`, `out_of_order`, and more.
5. Completeness and freshness are tracked as SLOs, with alerts and runbooks.

It is a lab and a reference, not a product. The point is to make delivery guarantees observable and to document why each decision was made.

## Architecture

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/diagrams/architecture-dark.png">
  <img src="docs/diagrams/architecture-light.png" alt="Architecture: a client places an order in orders, which writes the order and an outbox row to Postgres and publishes the event to Kafka; notifier consumes it and writes a notification. Both services send checkpoints, logs and traces over OTLP to the OTel Collector, which stores them in ClickHouse and exposes span metrics that Prometheus scrapes. ClickHouse also reads the outbox read-only and the topic with an observer consumer group. Grafana queries ClickHouse and Prometheus; an engineer follows its alerts.">
</picture>

The interactive version, with the source behind each component, is [`docs/diagrams/architecture.html`](docs/diagrams/architecture.html) (open it locally). It is generated with [Archify](https://github.com/tt-a1i/archify) from [`docs/diagrams/architecture.json`](docs/diagrams/architecture.json).

Three independent sources are reconciled per event:

| Source | Proves |
|---|---|
| Outbox (Postgres) | The event was committed with the state change |
| Broker (Kafka) | The event reached the topic, how many times |
| Checkpoints (OTel) | What each service says it did |

## Running the lab

Requirements: Docker (Colima or Docker Desktop) with about 4 GB for the VM, Go 1.27 (the service binaries are cross-compiled on the host), and Chrome or Firefox for Grafana (Grafana 13 does not work in Safari 17).

```sh
cp .env.example .env     # then set the passwords
make up                  # build the services, start the stack, apply the ClickHouse schema
make smoke               # end-to-end check, about 2 min
```

- `make load` places up to 2 orders/s for 30 minutes with no faults, then checks that every order was processed and no anomaly was raised (`D=<seconds> R=<orders/s>` to change it). On a 2-vCPU VM it passes at `R=1` with `notifier` in safe mode; see [`docs/verification.md`](docs/verification.md).
- Anomalies dashboard: http://localhost:3000/d/observe-kit-anomalies (anonymous viewer). Click an `event_id` to open its lifecycle, trace and logs.
- Services dashboard (rate, errors, p95 duration per span, from Prometheus): http://localhost:3000/d/observe-kit-red.
- Grafana and the collector do not pick up changed config files by themselves: run `docker compose restart grafana` (dashboards, alerts) or `docker compose restart otel-collector`.
- Rule thresholds live in `audit.settings` (`grace_seconds`, `freshness_seconds`); change one with `./scripts/settings.sh <name> <value>`.
- `orders` API: `POST http://localhost:18080/orders` with `{"customer_id": "c1", "amount_cents": 500}`.
- `notifier` runs in `naive` mode by default. Switch with `NOTIFIER_MODE=safe docker compose up -d notifier`; the scenarios read the running mode and check the matching expectation.
- On a laptop, keep the machine awake during long runs (`caffeinate -i make smoke` on macOS): a sleeping host freezes the VM and the checks time out.

## Fault scenarios

Each scenario reproduces a real delivery defect, and the lab must detect it. Each one checks that its event raises the expected anomaly and no other, for the mode `notifier` is running in. `make scenario-reset` turns every fault off.

| Command | Fault | `naive` | `safe` |
|---|---|---|---|
| `make scenario-mark-fails` | Outbox publishes, then fails to mark the row | `duplicate_publish`, `duplicate_processing` | `duplicate_publish` (info) |
| `make scenario-handler-fails` | Consumer commits the offset before the handler fails | `unrecovered_failure` | none |
| `make scenario-slow-consumer` | `notifier` holds the event 40 s | `late` | `late` |
| `make scenario-poison` | Payload that is not JSON, from a producer with no checkpoints | `unrecovered_failure`, `missing_checkpoint` | `discarded`, `missing_checkpoint` |
| `make scenario-broker-down` | Kafka stops until the event is reported | `stuck_in_outbox`, then `late` only: delivered, no loss | same |
| `make scenario-telemetry-loss` | The collector is down longer than the SDK retries | `missing_checkpoint`: delivered, but its audit trail was lost | same |

The first two are real defects found in [hexagolab](https://github.com/davicafu/hexagolab). The lab's two reference services (`orders`, `notifier`) reproduce them in a `naive` mode and fix them in a `safe` mode, so the walkthrough is: detect, fix, and show the anomaly disappear. Auditing hexagolab itself comes later.

## CI

`.github/workflows/ci.yml` runs `go vet`, `golangci-lint`, `go test -race`, validates the collector and Prometheus configs, on every push. The end-to-end job (the stack, `make smoke` and every scenario, once with `notifier` in `naive` mode and once in `safe` mode) runs only when started by hand from the Actions tab (`workflow_dispatch`), because it takes most of an hour. The CI stack gets throwaway passwords generated in the job.

## SLOs and alerts

| SLI | Objective | Alert |
|---|---|---|
| Completeness: events processed or discarded / events committed | 99.9 % | `Completeness SLO burn` |
| Freshness: events processed within 30 s of commit | 99 % | `Freshness SLO burn` |

- Both are computed per consumer group in `audit.slo`, leaving out events still inside the grace window. The anomalies dashboard shows them over 24 h, plus the burn rate.
- A burn alert fires when the error budget burns more than 14.4 times too fast in both windows (1 h and 5 min). `Delivery anomalies` fires once per rule with an `error` or `warning` anomaly in the last hour.
- `Broker observer stalled` fires when ClickHouse has stopped reading the topic for 3 minutes. Broker-side reconciliation is blind then, and new events look `lost_before_broker`. `make observer-reset` recreates the consumer.
- Each alert links its runbook in [`docs/runbooks/`](docs/runbooks/).
- **Demo mode**: `make slo-demo` shortens the windows to 10 min / 3 min so alerts fire within minutes of a scenario; the dashboard shows "DEMO MODE" while it is on. `make slo-normal` restores the defaults.
- Thresholds and objectives are rows in `audit.settings`; change one with `./scripts/settings.sh <name> <value>`.
- Alerts are visible in Grafana (Alerting → Alert rules). No contact point is configured, so nothing is sent.

## Auditing your own service

observe-kit depends only on a contract, never on service names. A service is audited when it:

1. Sends Kafka messages with the headers `event_id`, `event_type`, `producer`, `occurred_at` and `traceparent`.
2. Emits an OTel log event per lifecycle state (`audit.event.committed`, `audit.event.published`, `audit.event.consumed`, `audit.event.processed`, `audit.event.failed`, `audit.event.discarded`).
3. Optionally, emits `audit.action` records for the audit trail.

The full contract is in [`PRODUCT_SPEC.md` §6](./PRODUCT_SPEC.md#6-the-contract).

## Project layout (planned)

```
observe-kit/
├── compose.yaml
├── Makefile
├── .env.example
├── go.mod
├── cmd/{orders,notifier}/      # reference producer and consumer
├── internal/                   # envelope, checkpoints, faults (shared by both)
├── config/
│   ├── otelcol/
│   ├── clickhouse/             # audit schema, Kafka and PostgreSQL engines, reconciliation
│   ├── prometheus/
│   ├── tempo/
│   └── grafana/{provisioning,dashboards}/
├── scripts/                    # smoke test, scenarios
└── docs/
    ├── adr/
    ├── runbooks/
    └── archive/                # previous spec versions
```

## Roadmap

- Audit the OpenTelemetry Demo's Kafka path to prove the contract across languages
- Tamper-evident audit trail (hash chain)
- Kubernetes deployment

## License

MIT (TBD)
