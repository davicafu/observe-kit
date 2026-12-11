# observe-kit — Product Spec

| | |
|---|---|
| **Status** | Draft v0.2 (refocused on event-delivery auditing; v0.1 kept in [`docs/archive/`](./docs/archive/PRODUCT_SPEC-v0.1.md)) |
| **Owner** | TBD |
| **Last updated** | 2026-11-18 |
| **Related** | [`README.md`](./README.md), `docs/adr/` |

---

## 1. Summary

observe-kit is a local, reproducible lab for **auditing event-driven microservices**. It answers two questions that tracing and dashboards alone cannot:

1. **Did every event arrive?** For every event a service commits, observe-kit shows how far it got (committed → published → consumed → processed). It detects events that were lost, duplicated, late, stuck or silently discarded.
2. **Who did what, and when?** An immutable, queryable audit trail of actions on business entities, linked to the traces that produced them.

It runs with Docker Compose on Kafka, the OpenTelemetry Collector, ClickHouse and Grafana. It is a **lab and reference**, not a product: its value is in making delivery guarantees testable and in documenting every design decision.

## 2. Problem and motivation

- Event-driven systems *claim* delivery guarantees (at-least-once, transactional outbox, idempotent consumers), but almost nobody verifies them continuously. A trace shows one request. It does not tell you that a message was never processed.
- Delivery defects are silent by nature. A lost message produces no error, no failed span and no 5xx.
- Concrete evidence: hexagolab, an existing service of the author, has these defects today (verified in its code). observe-kit's reference services reproduce them on purpose in their `naive` mode (§7.4), and hexagolab itself is audited in a later milestone (§14):
  - **D1 Duplicate publish.** The outbox worker publishes and then marks the row as processed. If the mark fails, the event is published again on the next poll.
  - **D2 Silent loss in the consumer.** The consumer uses `kafka-go` `ReadMessage` with a `GroupID`, which commits the offset automatically, and the handler returns no error. A message whose processing fails is never retried and leaves no trace.
  - **D3 No event identity on the wire.** The published message carries neither the outbox event ID nor trace context, so producer and consumer records cannot be correlated.

## 3. Goals

| ID | Goal |
|---|---|
| G1 | One command brings up the stack on a laptop. All configuration is code. |
| G2 | **Reconciliation**: every event has a known lifecycle state, and the anomalies in §8.2 are detected automatically. |
| G3 | **Independent evidence**: reconciliation does not rely only on what services report about themselves. The outbox and the broker are read directly as well (§7.3). |
| G4 | **Audit trail**: actions on entities are recorded immutably and can be queried by entity, actor and time, with a link to the trace. |
| G5 | **Audit SLOs**: completeness and freshness are measured as SLIs, with alerts. |
| G6 | **Reproducible fault scenarios**: each anomaly type has a scenario that triggers it, and the lab detects it. |
| G7 | **Contract-based**: any service that follows §6 is audited without changes to observe-kit. |

## 4. Non-goals (v1)

- **Enforcing** exactly-once delivery. observe-kit detects violations and does not prevent them.
- Legal or compliance-grade tamper-proofing of the audit trail (a hash chain is on the roadmap).
- General APM: no RED dashboards per service, no log platform (Loki), no BI tool (Superset).
- Building a demo shop. The workload is two minimal reference services (§7.4), and later hexagolab.
- Production hardening, multi-broker Kafka, Kubernetes, multi-tenancy.

## 5. Glossary

| Term | Meaning |
|---|---|
| **Event** | A fact a service commits and publishes, identified by a stable `event_id` |
| **Hop** | One producer → topic → consumer-group step in an event's path |
| **Checkpoint** | A record that an event reached a lifecycle state at a hop (§6.2) |
| **Lifecycle state** | `committed`, `published`, `consumed`, `processed`, `failed`, `discarded` |
| **Anomaly** | A lifecycle that violates the expected guarantee (§8.2) |
| **Audit record** | An entry in the audit trail: actor, action, entity, outcome (§6.3) |
| **Grace window** | The time an event may be in flight before a missing state becomes an anomaly |

## 6. The contract

This is what a service must do to be audited. observe-kit depends only on this contract, never on service names.

### 6.1 Message envelope (Kafka headers)

| Header | Required | Notes |
|---|---|---|
| `event_id` | yes | UUID, stable across retries. With an outbox, it is the outbox row ID. |
| `event_type` | yes | For example `user.updated` |
| `producer` | yes | The producer's `service.name` |
| `occurred_at` | yes | RFC 3339 timestamp of the business fact |
| `traceparent`, `tracestate` | yes | W3C trace context, so the consumer span continues the trace |

The message key is the aggregate ID, so ordering per entity is preserved.

### 6.2 Checkpoints

Each service emits one OTel log event per lifecycle state it owns:

| Event name | Emitted by | When |
|---|---|---|
| `audit.event.committed` | producer | The event is written to the outbox (same transaction as the state change) |
| `audit.event.published` | producer | The broker acknowledged the write |
| `audit.event.consumed` | consumer | The message was read |
| `audit.event.processed` | consumer | The handler succeeded |
| `audit.event.failed` | consumer | The handler failed (with `error.type`) |
| `audit.event.discarded` | either | The event was dropped on purpose (poison message), with a reason |

Attributes follow the OTel messaging semantic conventions where they exist: `messaging.message.id` (= `event_id`), `messaging.system`, `messaging.destination.name`, `messaging.destination.partition.id`, `messaging.kafka.offset`, `messaging.consumer.group.name`. These conventions are not yet stable, so the semconv version is pinned and documented.

- Checkpoints are **never sampled**. Reconciliation must not depend on traces, which may be sampled.
- The checkpoint name goes in the log record's `EventName` field, which the collector's ClickHouse exporter stores in the `EventName` column of `otel_logs`. In Go, checkpoints are emitted with the `go.opentelemetry.io/otel/log` Logger (`Record.SetEventName`, stable since v1.47.0). The `otelzap` bridge does not set `EventName`, so it is fine for ordinary logs but not for checkpoints.
- Payloads are never copied into checkpoints. Only identifiers and metadata are.

### 6.3 Audit records

An audit record is an OTel log event named `audit.action` with:

| Attribute | Notes |
|---|---|
| `actor.id`, `actor.type` | Pseudonymous ID (`user`, `service`, `system`). Never an email or name. |
| `audit.action` | For example `user.update` |
| `entity.type`, `entity.id` | The entity acted on |
| `audit.outcome` | `success`, `denied`, `error` |
| `audit.reason` | Optional, for `denied` and `error` |

The trace context is attached automatically, so each record links to its trace.

### 6.4 Traces

Producer and consumer spans follow the messaging semconv. The consumer continues the producer's trace through `traceparent`, so one trace crosses the queue. Traces are a debugging aid. They are not a source of truth for reconciliation.

## 7. Architecture

### 7.1 Components

| Component | Responsibility |
|---|---|
| **`orders`** (Go, this repo) | Reference producer: writes an order and its outbox row in one transaction, and a relay publishes the outbox to Kafka (§7.4) |
| **`notifier`** (Go, this repo) | Reference consumer of order events (§7.4) |
| **Postgres** | Stores for `orders` (orders, outbox) and `notifier` (notifications, processed events) |
| **Kafka** | Single-node broker in KRaft mode |
| **OTel Collector (contrib)** | Receives OTLP (checkpoints, audit records, traces, metrics). Scrapes Kafka consumer lag with the `kafkametrics` receiver. |
| **ClickHouse** | Audit store: checkpoints, audit trail, broker observer, reconciliation (§7.3) |
| **Prometheus** | Kafka lag, collector health, audit SLIs |
| **Grafana** | Dashboards and alerting over ClickHouse (official ClickHouse datasource) and Prometheus. Traces are stored in ClickHouse and shown with the datasource's trace view, so no Tempo |

### 7.2 Data flow

```
orders ──(Kafka: order events)──▶ notifier
   │                                 │
   └──── OTLP: checkpoints, audit records, traces ────▶ OTel Collector ──▶ ClickHouse, Prometheus

ClickHouse also reads, independently of the services:
  - Kafka topics (Kafka table engine, own consumer group)  → broker_messages
  - the orders outbox table (PostgreSQL table engine, read-only user) → outbox_events
```

### 7.4 Reference services and modes

The reference services are deliberately small. Each has a `naive` mode that reproduces a common real defect and a `safe` mode that fixes it, so every scenario can show detect → fix → verify.

| Service | `naive` (default) | `safe` |
|---|---|---|
| `orders` relay | Publishes, then marks the outbox row. A failed mark republishes the event (D1). | Same. Duplicate publishes are inherent to at-least-once delivery and are fixed on the consumer side. |
| `notifier` | `ReadMessage` auto-commits the offset before processing (D2), and there is no deduplication | `FetchMessage`, deduplicates by `event_id` in the same transaction as the side effect, retries with backoff, commits the offset only after success, discards poison messages explicitly |

Faults are toggled at runtime through `POST /admin/faults` on each service. The endpoint is reachable only inside the compose network.

### 7.3 Three independent sources

Reconciliation compares three sources that fail independently:

| Source | What it proves | How it is read |
|---|---|---|
| Outbox (Postgres) | The event was committed together with the state change | ClickHouse PostgreSQL table engine, read-only user |
| Broker (Kafka) | The event reached the topic, how many times, at which offset | ClickHouse Kafka table engine as an observer consumer group, using the `_headers`, `_offset` and `_partition` virtual columns |
| Checkpoints (OTel) | What each service says it did | Collector → ClickHouse exporter |

A service that reports `processed` for an event the broker never received, or the reverse, is itself an anomaly.

## 8. Reconciliation

### 8.1 Model

- `event_lifecycle`: one row per (`event_id`, hop) with the timestamp of each state, built from the three sources.
- It is recomputed periodically with ClickHouse refreshable materialized views (`REFRESH EVERY`), which are production-ready in the pinned 26.8 LTS with no experimental setting. Without Keeper, the last-refresh time is lost on restart, which is acceptable for a lab.
- The ClickHouse Kafka engine can deliver a message more than once after a failure, so `broker_messages` is deduplicated on (topic, partition, offset) before counting duplicates.

### 8.2 Anomaly types

| Anomaly | Rule | Real example |
|---|---|---|
| `stuck_in_outbox` | Committed, not published after the grace window | Broker down |
| `lost_before_broker` | Marked as published in the outbox, absent from the broker | Defect in the publisher |
| `duplicate_publish` | More than one broker message with the same `event_id`. Severity `info`: expected under at-least-once delivery, harmless if consumers are idempotent. | D1 |
| `missing_checkpoint` | In the broker, with no `published` checkpoint from its producer after the grace window. Severity `warning`: delivery may be fine, but the audit trail is not. | Collector down; uninstrumented producer |
| `lost_in_consumer` | In the broker and past the group's committed offset, with no `processed`, `failed` or `discarded` | Consumer crashes mid-processing |
| `unrecovered_failure` | `failed`, offset already committed, and no later `processed` after the grace window. The failure is visible, but the message is still lost. | D2 |
| `duplicate_processing` | More than one `processed` for the same (`event_id`, consumer group) | Non-idempotent consumer + D1 |
| `late` | `processed − committed` above the freshness threshold | Consumer lag |
| `out_of_order` | For one key, processing order differs from offset order | Concurrent consumers |
| `unidentified` | Broker message with no `event_id` header | D3 |
| `discarded` | Explicit discard. It is not silent, but it is reported. | Poison message |

Grace windows and thresholds are configuration, not code.

### 8.3 Correctness requirement

Under steady load with no faults, the lab reports **zero anomalies**. A false positive is a defect in observe-kit.

## 9. Audit SLOs and alerting

| SLI | Definition | Default objective |
|---|---|---|
| Completeness | Events that reach `processed` or `discarded` / events committed, excluding those still inside the grace window | 99.9% |
| Freshness | Events processed within 30 s of `committed` | 99% |

- Alerts on anomaly counts and SLO burn rate, each with a runbook in `docs/runbooks/`.
- An alert on the observer itself: when ClickHouse stops reading the topic, broker-side reconciliation is blind and every new event looks `lost_before_broker`.
- A short-window demo mode, clearly labeled, makes alerts fire within minutes.

## 10. Fault scenarios

| Command | Fault | Expected detection |
|---|---|---|
| `make scenario-mark-fails` | The `orders` relay fails to mark the outbox row after publishing (D1) | `duplicate_publish`, plus `duplicate_processing` in `naive` mode only |
| `make scenario-handler-fails` | The consumer's handler fails after the offset was auto-committed (D2) | `unrecovered_failure` |
| `make scenario-slow-consumer` | `notifier` adds latency | `late`, freshness SLO burn |
| `make scenario-poison` | An undecodable payload | `discarded` |
| `make scenario-broker-down` | Kafka stops for 1 minute | `stuck_in_outbox`, then recovery with no loss |
| `make scenario-telemetry-loss` | The collector is down longer than the SDK export retries | `missing_checkpoint`, with the event still delivered |
| `make scenario-reset` | Removes all faults | — |

The intended narrative for each real defect: **detect** it with observe-kit, **fix** it in the service, and **show** the anomaly disappear under the same scenario.

## 11. Repository and tooling

- One Go module at the repo root for `notifier` and tooling.
- No shared Go library for the contract in v1. Code shared by `orders` and `notifier` lives in `internal/`. A public library is extracted only when a service outside this repository needs it.
- When hexagolab is audited (M5), its changes (Postgres wiring, envelope headers, checkpoints) are made in its own repository.
- `Makefile` targets: `up`, `down`, `load`, `smoke`, `scenario-*`.
- Image versions pinned. `.env.example` documents every variable. No secrets committed.
- ADRs in `docs/adr/` for: three independent sources, checkpoints as unsampled OTel log events, ClickHouse as the audit store, Grafana as the single UI, no shared library in v1.

### 11.1 CI

1. `go vet`, `golangci-lint`, `go test ./...`.
2. Config validation: collector config, Prometheus config, ClickHouse schema applied to an empty instance.
3. End-to-end: `compose up`, `make smoke`, then each scenario asserts its expected anomaly **and** that no other anomaly appears.

### 11.2 Smoke test

Publishes an event with a known `event_id` and asserts within 60 s that ClickHouse shows it as `processed` at both hops, found in all three sources, with a trace in ClickHouse that crosses the queue.

## 12. Non-functional requirements

| Area | Requirement |
|---|---|
| Startup | `make up` healthy in under 3 minutes after images are pulled |
| Footprint | 4 GB RAM or less under steady load |
| Correctness | Zero anomalies under steady load with no faults (§8.3) |
| Overhead | Checkpoint emission overhead on producer and consumer latency is measured and documented |
| Data safety | Payloads are never stored in the audit store. ClickHouse reads Postgres with a read-only user. The audit-trail writer can insert but not update or delete. |

## 13. Acceptance criteria (v1)

- [ ] `make up && make smoke` passes locally and in CI.
- [ ] Every scenario in §10 produces its expected anomaly within 2 minutes, and no other anomaly.
- [ ] Steady load for 30 minutes produces zero anomalies.
- [ ] The D1 and D2 patterns are detected with the reference services in `naive` mode, and the defect anomalies (`duplicate_processing`, `unrecovered_failure`) disappear in `safe` mode under the same faults.
- [ ] From an anomaly in Grafana, a user reaches the event's lifecycle, then its trace, in 3 clicks or fewer.
- [ ] The audit trail returns the full history of an entity, each record linked to its trace.
- [ ] A new service that follows §6 is audited with no change to observe-kit.
- [ ] README has an architecture diagram and a short GIF of one detect → fix → verify walkthrough.

## 14. Milestones (vertical slices)

| Milestone | Scope | Exit criteria |
|---|---|---|
| **M1: One event, end to end** | `orders` and `notifier` with both modes, envelope and checkpoints, Kafka, collector, ClickHouse with the three sources, `duplicate_publish`, `duplicate_processing` and `unrecovered_failure` rules, one Grafana panel, smoke test | D1 and D2 are detected in `naive` mode and the defect anomalies disappear in `safe` mode |
| **M2: All anomalies and SLOs** | `notifier`, remaining rules, fault scenarios, audit SLOs, alerts, runbooks. Correlation of the three signals around each anomaly: a link from every anomaly to its trace, RED metrics derived from spans (collector `spanmetrics` → Prometheus), and application logs exported through OTel with their `trace_id` into ClickHouse (no separate log backend) | Every scenario passes in CI; from any anomaly an engineer reaches the event's trace and logs in Grafana |
| **M3: Audit trail** | `audit.action` records, immutable table, entity timeline in Grafana | Entity history query works |
| **M4: Ship** | ADRs, README, GIF, overhead measurements | All acceptance criteria checked |
| **M5: Audit hexagolab** | Once its gRPC suite is stable: Postgres wiring, envelope and checkpoints on its outbox use case, detect → fix → verify D1–D3 on a real service | hexagolab is audited with no change to observe-kit (G7) |

## 15. Risks and mitigations

| Risk | Mitigation |
|---|---|
| False positives from events still in flight | Grace windows. Steady-load zero-anomaly test in CI. |
| Clock skew between services | Order by broker offsets and broker timestamps where possible. Never compare timestamps from two services without a tolerance. |
| ClickHouse Kafka engine redelivers after a failure | Deduplicate on (topic, partition, offset) |
| Messaging semconv is not stable | Pin the semconv version and document it |
| Checkpoint emission fails while the business operation succeeds | The broker and outbox sources still see the event. The mismatch is reported, not hidden. |
| Laptop resource limits | Single-node Kafka, short retention, memory limits per container |

## 16. Open questions

1. GitHub owner / Go module path (`github.com/<you>/observe-kit`) and license (MIT assumed).
2. ~~Reconciliation mechanism~~ Resolved: refreshable materialized views (§8.1).
3. ~~Alerting~~ Resolved: Grafana Alerting. The `grafana-clickhouse-datasource` plugin declares alerting support, so anomaly and SLO alerts query ClickHouse directly and Prometheus is not needed for alert rules.
4. Second workload on the roadmap: the OpenTelemetry Demo already has a Kafka path (`checkout` → `orders` → `accounting`, `fraud-detection`). Is it worth auditing it later to prove G7 across languages?
5. Is a hosted read-only instance wanted for the portfolio, or only screenshots and a GIF?
