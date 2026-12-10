# observe-kit

A local lab for **auditing event-driven microservices**. It verifies that every event a service commits is published, delivered and processed, and it detects the ones that were lost, duplicated, late or silently dropped. It also keeps an immutable audit trail of who did what, linked to traces.

Built on Kafka, OpenTelemetry, ClickHouse and Grafana.

> **Status:** in design. See [`PRODUCT_SPEC.md`](./PRODUCT_SPEC.md) for scope, decisions and acceptance criteria.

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

```mermaid
flowchart LR
  hx[orders<br/>outbox + relay] -- Kafka --> nt[notifier<br/>consumer]
  hx -. outbox table .-> pg[(Postgres)]

  hx & nt -- OTLP: checkpoints, audit records, traces --> col[OTel Collector]
  col --> ch[(ClickHouse)]
  col --> tempo[Tempo]
  col --> prom[Prometheus]

  pg -- PostgreSQL engine, read-only --> ch
  kafka[(Kafka topics)] -- Kafka engine, observer group --> ch

  ch & tempo & prom --> grafana[Grafana]
```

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

- Anomalies dashboard: http://localhost:3000/d/observe-kit-anomalies (anonymous viewer).
- `orders` API: `POST http://localhost:18080/orders` with `{"customer_id": "c1", "amount_cents": 500}`.
- `notifier` runs in `naive` mode by default. Switch with `NOTIFIER_MODE=safe docker compose up -d notifier`; the scenarios read the running mode and check the matching expectation.
- On a laptop, keep the machine awake during long runs (`caffeinate -i make smoke` on macOS): a sleeping host freezes the VM and the checks time out.

## Fault scenarios

Each scenario reproduces a real delivery defect, and the lab must detect it. The first two exist today (M1); the rest arrive in M2.

| Command | Fault | Detected as |
|---|---|---|
| `make scenario-mark-fails` | Outbox publishes, then fails to mark the row | `duplicate_publish` (+ `duplicate_processing` if the consumer is not idempotent) |
| `make scenario-handler-fails` | Consumer commits the offset before the handler fails | `unrecovered_failure` |
| `make scenario-slow-consumer` | Consumer lag | `late`, freshness SLO burn |
| `make scenario-poison` | Undecodable payload | `discarded` |
| `make scenario-broker-down` | Kafka down for 1 minute | `stuck_in_outbox`, then recovery |

The first two are real defects found in [hexagolab](https://github.com/davicafu/hexagolab). The lab's two reference services (`orders`, `notifier`) reproduce them in a `naive` mode and fix them in a `safe` mode, so the walkthrough is: detect, fix, and show the anomaly disappear. Auditing hexagolab itself comes later.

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
