# observe-kit — Product Spec

| | |
|---|---|
| **Status** | Draft v0.1 |
| **Owner** | TBD |
| **Last updated** | 2026-11-18 |
| **Related** | [`README.md`](./README.md), `docs/adr/` |

---

## 1. Summary

observe-kit is a self-contained, reproducible observability stack that runs locally with Docker Compose. It shows how a modern backend becomes observable end-to-end: OpenTelemetry instrumentation, a vendor-neutral collector pipeline, traces (Tempo), metrics (Prometheus), logs (Loki), operational dashboards and SLOs (Grafana), alerting (Alertmanager), and product-level exploratory analytics (ClickHouse + Superset).

It has two parts:

- **The platform** (the product): the pipeline, backends, dashboards, SLO tooling and analytics. It is **workload-agnostic**: any OTLP-emitting service that follows the conventions in §6 is picked up automatically.
- **The example workload**: a small Go e-commerce system plus a load generator and fault injection. It exists only to produce realistic signals and incidents, and can be replaced or extended.
- **A plugged-in external service**: [hexagolab](https://github.com/davicafu/hexagolab), an existing Go service that was not designed for this project. It proves that the platform works for any service that follows §6 (§8.5).

## 2. Problem and motivation

- Observability demos usually show one pillar in isolation (a dashboard, a trace view) and skip the hard parts: correlation between signals, sampling trade-offs, SLOs that drive alerting, and the gap between operational metrics and product questions.
- Engineers evaluating or learning OTel lack a single, runnable reference where every decision is explicit and testable.
- As a portfolio piece, the project must show judgment, not just tool installation: why each component exists, what it costs, and how the pieces connect.

## 3. Goals

| ID | Goal |
|---|---|
| G1 | One command brings up a working stack on a laptop, with all configuration as code (no manual UI setup). |
| G2 | Every request is traceable across services, and traces, metrics and logs are mutually navigable through `trace_id` and exemplars. |
| G3 | Service KPIs (RED + saturation) are available for **any** service without per-service dashboard work. |
| G4 | SLOs are declared as code and drive multi-window, multi-burn-rate alerts with runbooks. |
| G5 | High-cardinality, product-level questions can be answered in Superset over spans and business events. |
| G6 | Reproducible incident scenarios demonstrate detection → investigation → root cause. |
| G7 | The platform is reusable: plugging in a new service needs only OTLP export plus the conventions in §6. |
| G8 | CI validates every config file and runs an end-to-end smoke test. |

## 4. Non-goals (v1)

- Production hardening: HA, multi-node storage, authentication/TLS between components, long-term retention.
- Kubernetes deployment (roadmap).
- Multi-tenancy.
- Continuous profiling, eBPF instrumentation, RUM and synthetic monitoring (roadmap).
- A polished frontend for the demo shop. The workload is API-only.
- Vendor SaaS backends. The collector makes them easy to add, but none are shipped.

## 5. Users and use cases

| Persona | Need | Key flows |
|---|---|---|
| **Reviewer / recruiter** | Understand the project's value in under 5 minutes | README → screenshots/GIF → `make up-full` → one guided scenario |
| **Backend engineer** | Learn how to instrument a Go service correctly | `pkg/otelkit`, example services, conventions |
| **SRE / platform engineer** | Reuse the pipeline, SLO tooling and dashboards for their own services | "Instrument your own service", `slos/`, collector config |
| **Product / data analyst** | Explore behavior by customer segment, release or funnel step | Superset boards over ClickHouse |

## 6. Signal conventions (the contract)

This is what makes the platform generic. Dashboards, SLOs and analytics depend only on these conventions, never on service names.

### 6.1 Resource attributes

| Attribute | Required | Notes |
|---|---|---|
| `service.name` | yes | Becomes `service_name` in Prometheus and Loki (promoted resource attribute) |
| `service.version` | yes | Release comparison and deploy annotations |
| `deployment.environment.name` | yes | `demo` by default |
| `service.instance.id` | recommended | Becomes `instance` in Prometheus |
| `service.namespace` | optional | Groups services into systems |

### 6.2 Semantic conventions

- Stable HTTP semconv: `http.request.method`, `http.route`, `http.response.status_code`, `server.address`, `error.type`.
- Server latency metric: `http.server.request.duration` (histogram, seconds). Bucket boundaries are fixed and documented, because SLO thresholds must sit on a boundary (§9.2).
- DB client spans follow DB semconv (`db.system.name`, `db.operation.name`, `db.collection.name`).
- Span status: `ERROR` on 5xx and unhandled errors. 4xx responses are not span errors on the server side.

### 6.3 Logs

- Structured logs via OTLP. Every record emitted inside a span carries `trace_id` and `span_id`.
- Services also write JSON to stdout so that `docker compose logs` stays useful.
- Severity follows OTel severity numbers. `slog` levels map 1:1.

### 6.4 Business events

- A business event is an **OTel log record with an `event.name`** (for example `checkout.started`, `order.placed`, `payment.failed`).
- Event attributes are namespaced by domain (`order.amount`, `order.items_count`, `payment.method`). Shared dimensions use common keys (`customer.tier`, `customer.region`).
- Events are **never sampled**. They are the source of truth for product metrics.
- PII is forbidden in attributes. The collector enforces this with a deny-list (`user.email`, `user.name`, `client.address`, …) as a last line of defense.

### 6.5 Cardinality rules

- Prometheus labels are limited to low-cardinality attributes (service, route, method, status class, version).
- High-cardinality attributes (customer id, order id, region × tier × version combinations) go to traces, logs and ClickHouse only.

## 7. Architecture

### 7.1 Components

| Component | Responsibility | Notes |
|---|---|---|
| **Example workload** | `gateway`, `orders`, `payments`, `inventory` (Go), Postgres | HTTP between services. `orders` persists to Postgres. All services expose fault-injection admin endpoints. |
| **`pkg/otelkit`** | Thin Go bootstrap: TracerProvider, MeterProvider, LoggerProvider, propagators, runtime metrics, `slog` bridge, HTTP middleware, `Event()` helper | A thin layer over OTel contrib (`otelhttp`, `autoexport`, `otelslog`, runtime instrumentation): it wires them together and applies the §6 defaults, and never reimplements what contrib already provides. Honors standard `OTEL_*` env vars. Returns a single shutdown func that flushes everything. |
| **OTel Collector (contrib)** | Receive, process and route all signals | See §7.3 |
| **Prometheus (≥ 3.x)** | Metrics storage, recording rules, alert evaluation | Native OTLP receiver, exemplar storage enabled, `service.name` promoted to a label |
| **Tempo** | Trace storage and TraceQL search | Local filesystem backend |
| **Loki (≥ 3.x)** | Log storage | Native OTLP ingestion. `service_name` and `deployment_environment_name` as index labels, everything else as structured metadata. |
| **Grafana** | Dashboards, explore, correlations | Datasources and dashboards provisioned. Anonymous viewer enabled. |
| **Alertmanager** | Alert routing and grouping | Routes to `alert-sink` |
| **`alert-sink`** (Go) | Alertmanager webhook receiver | Re-emits each alert as an OTel event (`alert.firing` / `alert.resolved`), so alerts appear in Loki and ClickHouse for incident analytics |
| **ClickHouse** | Analytical store for spans, logs and events | Populated by the collector's ClickHouse exporter. Materialized views for events (§10). |
| **Superset** | Exploratory analytics and boards | Custom image with the ClickHouse driver. Metadata DB on Postgres. Dashboards imported at boot. |
| **k6** | Load generation and scenario traffic | Steady, spike and scenario scripts |

### 7.2 Compose profiles

| Profile | Contents | Target RAM |
|---|---|---|
| `core` | workload, Postgres, collector, Prometheus, Tempo, Loki, Grafana, Alertmanager, alert-sink | ~3 GB |
| `analytics` | ClickHouse, Superset (+ its metadata DB) | +~2.5 GB |
| `load` | k6 | small |

### 7.3 Collector pipelines

Sampling must not distort metrics or SLOs, so trace-derived metrics are computed **before** tail sampling, in a separate pipeline that reads from the same receiver.

```
receivers: otlp (grpc :4317, http :4318)

traces/derive:   otlp → memory_limiter → resource → [spanmetrics, servicegraph] (connectors)
traces/store:    otlp → memory_limiter → resource → redaction → tail_sampling → batch → [otlp/tempo, clickhouse]
metrics:         otlp, spanmetrics, servicegraph → memory_limiter → resource → batch → otlphttp/prometheus
logs:            otlp → memory_limiter → resource → redaction → batch → [otlphttp/loki, clickhouse]
```

- **resource**: sets `deployment.environment.name` when it is missing.
- **redaction**: PII deny-list on span and log attributes (§6.4).
- **tail_sampling** policies, in order:
  1. keep any trace with status `ERROR`
  2. keep traces with duration > 500 ms
  3. keep traces with attribute `observe_kit.debug = true`
  4. probabilistic baseline: 10%
- **spanmetrics**: RED for internal and client spans (DB calls, outbound HTTP), with explicit namespace and histogram buckets so metric names are stable.
- **servicegraph**: topology edges for the Grafana service graph.
- Collector self-telemetry is scraped by Prometheus (pipeline health dashboard).
- Scaling note (documented, not implemented): with more than one collector, tail sampling needs a `loadbalancing` exporter tier keyed on `trace_id`.

### 7.4 Signal sources of truth

| Question | Source | Sampled? |
|---|---|---|
| Request rate, errors, latency (SLIs) | SDK `http.server.request.duration` | No |
| Dependency RED, topology | spanmetrics / servicegraph connectors | No (pre-sampling) |
| Why was this request slow? | Traces in Tempo | Yes (tail) |
| What happened around it? | Logs in Loki | No |
| Product KPIs and funnels | Business events in ClickHouse | No |
| Ad-hoc slicing of request behavior | Spans in ClickHouse | Yes. Boards must say so. |

## 8. Example workload

### 8.1 Flow

`POST /checkout` on `gateway` → `orders` creates an order (Postgres) → `inventory` reserves stock → `payments` charges → `orders` confirms.

Also: `GET /products`, `GET /orders/{id}`, plus a background job in `orders` that expires stale reservations (shows non-HTTP root spans).

### 8.2 Business events emitted

`checkout.started`, `inventory.reserved`, `inventory.out_of_stock`, `payment.succeeded`, `payment.failed`, `order.placed`, `order.cancelled`. Shared dimensions: `customer.tier` (free/pro/gold), `customer.region`, `payment.method`.

### 8.3 Fault injection

Each service exposes `POST /admin/faults` (bound to the internal network only), taking JSON such as:

```json
{ "route": "POST /charge", "latency_ms": [400, 900], "latency_ratio": 0.3, "error_ratio": 0.0, "pool_size": null }
```

Faults are recorded as span events and as a gauge (`observe_kit_fault_active`), so the investigation can confirm the root cause.

### 8.4 Load profiles (k6)

- `steady`: constant arrival rate, realistic mix of reads and checkouts, randomized customer tier and region.
- `spike`: 5× ramp for 3 minutes.
- Scenario scripts combine a profile, fault toggles and a Grafana annotation.

### 8.5 Plugged-in external service: hexagolab

hexagolab is an existing Go service (Gin HTTP API, Postgres/SQLite, Kafka publisher and consumer) maintained in its own repository. It runs as a separate container built from that repository, not as an import, because its code lives under `internal/`.

- It is instrumented with the plain OTel Go SDK and contrib libraries, following §6, and **not** with `pkg/otelkit`. This keeps the proof honest: the platform must not depend on `otelkit` to pick a service up.
- The instrumentation work happens in the hexagolab repository. observe-kit only adds the compose service and its configuration.
- No dashboard, SLO or Superset board is written for it. It must appear through the generic, `service_name`-templated views alone (§13).
- Its Kafka producer and consumer are a second propagation path (messaging spans) that the e-commerce workload does not cover. Whether Kafka runs in the stack is an open question (§16).

## 9. Dashboards, SLOs and alerting

### 9.1 Grafana dashboards

All dashboards are templated on `service_name` (and `route` where relevant). None hard-code a service.

| Dashboard | Key panels |
|---|---|
| Service overview | Request rate, error ratio, p50/p95/p99 per service; top routes by error budget burn |
| Service detail | Latency heatmap with exemplars, errors by route and `error.type`, dependency RED (spanmetrics), recent error logs |
| SLOs | SLI vs objective, error budget remaining (30d), burn rate 5m/30m/1h/6h, budget consumption timeline |
| Service graph | Node graph from servicegraph metrics |
| Go runtime | Goroutines, heap, GC pauses, scheduler latency |
| Pipeline health | Accepted/refused/dropped per signal, exporter queue size, sampling keep ratio, ClickHouse/Loki/Tempo ingestion errors |

Deploys and scenario starts appear as **annotations** on every dashboard.

### 9.2 SLOs

- Declared in `slos/*.yaml` (Sloth spec format). `make slos` generates Prometheus recording and alerting rules into `config/prometheus/rules/slos/`, and CI fails if the generated files are stale.
- Default SLOs for the example workload:

| Service | SLI | Objective | Window |
|---|---|---|---|
| gateway `POST /checkout` | Availability (non-5xx) | 99.5% | 30d |
| gateway `POST /checkout` | Latency < 250 ms | 99% | 30d |
| orders `GET /orders/{id}` | Availability | 99.9% | 30d |

- Latency thresholds must coincide with a histogram bucket boundary (250 ms is a default bucket; 300 ms is not).
- Window note: for demo purposes, scenarios must trigger a burn alert within about 5 minutes. A `DEMO_FAST_BURN=1` mode shortens the alert windows. It is clearly labeled and off by default.

### 9.3 Alerting

- Multi-window, multi-burn-rate alerts (page: 14.4× over 1h/5m, ticket: 6× over 6h/30m, and so on), generated from the SLO specs.
- A few non-SLO alerts: collector dropping data, target down, Loki/Tempo ingestion errors.
- Every alert has `severity`, `service_name`, `summary` and `runbook_url` (→ `docs/runbooks/<alert>.md`).
- Alertmanager groups by `alertname, service_name` and sends to `alert-sink`.

### 9.4 Correlations (must work out of the box)

- Prometheus exemplars → Tempo trace.
- Tempo span → Loki logs (`tracesToLogsV2`, filtered by `trace_id`, ±1 m).
- Tempo span → Prometheus RED for that `service_name` + `http.route`.
- Loki log line → Tempo trace (derived field on `trace_id`).
- Tempo → node graph via servicegraph metrics.

## 10. Analytics (ClickHouse + Superset)

> **Under evaluation.** ClickHouse as the analytical store is decided. Superset as the UI is the current choice but costs about 2 GB of RAM and a slow bootstrap, so alternatives will be compared before M3 (§16). The data model in §10.1 does not depend on the UI.

### 10.1 Data model

- The collector's ClickHouse exporter writes spans and logs to its standard tables (`otel_traces`, `otel_logs`), with a TTL of 7 days.
- `config/clickhouse/` adds:
  - `business_events`: a materialized view over `otel_logs`, filtered to records with an event name, with typed columns for shared dimensions (`event_name`, `service_name`, `service_version`, `customer_tier`, `customer_region`, `trace_id`, `ts`) plus the full attribute map.
  - `request_spans`: a view over server spans with `http_route`, `status_code`, `duration_ms`, `service_version` and common attributes extracted.
  - `alerts`: a view over `alert.firing` / `alert.resolved` events.
- Domain-specific columns are opt-in through additional views. The base model works for any domain.

### 10.2 Superset boards

| Board | Dataset | Questions it answers |
|---|---|---|
| Trace explorer | `request_spans` | Which route × tier × region combinations are slowest or fail most? |
| Release comparison | `request_spans` | Did `v2` regress latency or errors, and for whom? |
| Business funnel | `business_events` | Checkout conversion by step, drop-off reasons, revenue by tier |
| Incident analytics | `alerts` | Alerts per service, time to resolve, noisiest SLOs |

- Boards built on sampled spans show a visible note: "based on tail-sampled traces (errors and slow traces over-represented)".
- Dashboards are exported as ZIP/YAML and imported idempotently at container start (`superset import-dashboards`), together with the database connection and datasets.

## 11. Repository and tooling

- One Go module at the repo root (Go ≥ 1.24). `pkg/otelkit` is importable on its own. It moves to its own module only when a service outside this repository imports it, so that the consumer does not inherit the workload's dependencies. hexagolab does not count, because it uses the plain SDK (§8.5).
- `Makefile` targets: `up`, `up-full`, `down`, `load`, `smoke`, `slos`, `lint`, `test`, `scenario-*`, `screenshots`.
- Image versions pinned in `compose.yaml` (no `latest`).
- `.env.example` documents every variable. No secrets committed.
- ADRs in `docs/adr/` for: collector-first pipeline, metrics-before-sampling, Sloth for SLOs, ClickHouse as the analytics store, OTel log events for business events, Compose over Kubernetes for v1.

### 11.1 CI (GitHub Actions)

1. `go vet`, `golangci-lint`, `go test ./...` (including `otelkit` tests that use in-memory exporters).
2. Config validation: `otelcol-contrib validate`, `promtool check rules/config`, `amtool check-config`, Loki and Tempo config check, Grafana dashboard JSON schema lint.
3. SLO rules regenerated and diffed (fail if stale).
4. End-to-end job: `compose up` with the `core` profile, short k6 run, `make smoke`.

### 11.2 Smoke test (`make smoke`)

1. Sends a request with a known `traceparent`.
2. Asserts within 60 s that:
   - Tempo returns the trace by ID, with spans from ≥ 3 services.
   - Prometheus has `http_server_request_duration_seconds_count` for every workload service, and at least one exemplar.
   - Loki returns ≥ 1 log line with that `trace_id`.
   - (analytics profile) ClickHouse has the span and an `order.placed` row in `business_events`.
   - Grafana and Superset health endpoints return 200, and the provisioned dashboards exist.

## 12. Non-functional requirements

| Area | Requirement |
|---|---|
| Startup | `make up` healthy in < 3 min on a cold cache after images are pulled. `up-full` in < 5 min. |
| Footprint | `core` ≤ 3 GB RAM, `full` ≤ 6 GB, at the `steady` load profile. |
| Overhead | Instrumentation adds < 5% p99 latency to the workload (measured and documented). |
| Reproducibility | Same commit gives the same dashboards, rules and boards. No manual steps. |
| Data safety | Demo only. Grafana/Superset admin passwords come from `.env`. Admin and fault endpoints are not published to the host. |
| Docs | Every component has a "why" in the README or an ADR. Every alert has a runbook. |

## 13. Acceptance criteria (v1)

- [ ] `make up-full && make load` produces data in all Grafana and Superset dashboards within 2 minutes, with no manual configuration.
- [ ] `make smoke` passes locally and in CI (`core` profile).
- [ ] From a latency exemplar, a user reaches the trace, then the correlated logs, in ≤ 3 clicks.
- [ ] `make scenario-latency` fires the checkout latency SLO alert (in `DEMO_FAST_BURN` mode) within 5 minutes, and the alert links to a runbook.
- [ ] `make scenario-errors` shows a deploy annotation in Grafana, and the Superset *Release comparison* board shows the regression isolated to `v2`.
- [ ] Adding a new OTLP service with the §6 conventions makes it appear in Service overview, Service graph and Trace explorer with zero dashboard changes. hexagolab proves this (§8.5).
- [ ] Adding a YAML file in `slos/` plus `make slos` produces working alerts and SLO dashboard rows.
- [ ] No PII attribute from the deny-list reaches Tempo, Loki or ClickHouse (covered by a test).
- [ ] README contains an architecture diagram, screenshots, and a short GIF of the incident walkthrough.

## 14. Milestones

| Milestone | Scope | Exit criteria |
|---|---|---|
| **M1: Signals flow** | `otelkit`, workload services, collector, Tempo, Prometheus, Loki, Grafana datasources and correlations | Smoke test for traces, metrics and logs passes |
| **M2: Operate** | Grafana dashboards, SLO specs and generation, Alertmanager, alert-sink, runbooks, fault injection, k6 | Latency scenario fires an alert end-to-end |
| **M3: Analyze** | ClickHouse exporter, views, Superset image and bootstrap, 4 boards | Release comparison and funnel boards show scenario effects |
| **M4: Ship** | CI, ADRs, screenshots/GIF, polish, footprint and overhead measurements | All acceptance criteria checked |

## 15. Risks and mitigations

| Risk | Mitigation |
|---|---|
| Collector component configs change between contrib releases | Pin the version. Validate config in CI. Upgrade deliberately, with notes. |
| Metric names differ depending on OTLP → Prometheus translation settings | Fix the translation strategy in Prometheus config. Assert names in the smoke test. |
| Superset is heavy and slow to bootstrap | Separate `analytics` profile, idempotent init script, healthchecks with generous start periods |
| 30-day SLO windows make demos unresponsive | `DEMO_FAST_BURN` mode, clearly labeled |
| Sampled spans mislead analytics | Events (unsampled) for product KPIs; explicit caveat on span-based boards |
| Laptop resource limits | Profiles, retention limits, memory limits per container |

## 16. Open questions

1. GitHub owner / Go module path (`github.com/<you>/observe-kit`) and license (MIT assumed).
2. ~~Should one of the example services embed an existing auth module, as a second example domain?~~ Resolved: hexagolab is plugged in as an external service (§8.5).
3. Fast-burn demo mode: keep it as a flag, or ship a separate `slos/demo/` set?
4. Is Grafana Alerting preferred over Prometheus + Alertmanager? (Current choice: Prometheus + Alertmanager, because the SLO rules are generated for Prometheus.)
5. Is a hosted read-only instance (for example a small VM with a public Grafana snapshot) wanted for the portfolio, or only screenshots and a GIF?
6. Analytics UI (§10): keep Superset, or replace it with one of these? To be researched before M3.
   - Grafana with the ClickHouse datasource: lightest, a single UI, but loses the "two tools, two jobs" story.
   - ClickStack (ClickHouse + OTel Collector + HyperDX UI; HyperDX is MIT, the rest Apache 2.0): OTel-native, but it overlaps with Grafana, Tempo and Loki, so it changes the architecture, not just the analytics UI.
   - Metabase: simpler BI setup, not lightweight either.
7. hexagolab uses Kafka (§8.5). Does Kafka run in the stack (more RAM, but messaging spans and a second propagation path), or does hexagolab run with Kafka disabled?
