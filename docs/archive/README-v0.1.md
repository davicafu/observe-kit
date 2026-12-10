# observe-kit

Observability demo stack for modern backend systems. It integrates OpenTelemetry instrumentation, distributed tracing, Prometheus metrics, Grafana dashboards, centralized logs, SLO-oriented views, and Superset analytics boards for exploratory analysis. The project is focused on making system behavior observable end-to-end: from request-level traces to service KPIs, alerting, and product-level analytical insights.

> **Status:** in design. See [`PRODUCT_SPEC.md`](./PRODUCT_SPEC.md) for scope, decisions and acceptance criteria.

---

## Why

Most observability demos stop at "here is a Grafana dashboard". observe-kit goes further and shows the whole loop:

1. A user request produces a **trace**, **metrics** and **logs** that share the same `trace_id`.
2. Those signals feed **service KPIs** (RED metrics) and **SLOs** with error budgets.
3. When an SLO burns too fast, an **alert** fires with a runbook link.
4. You follow the alert to an **exemplar**, then the **trace**, then the correlated **logs**, and you find the root cause.
5. **Superset** answers the questions Prometheus can't: high-cardinality, product-level analysis such as "which customer tier is most affected by the v2 release?"

The stack is **workload-agnostic**. The bundled Go services (a small e-commerce flow) are only there to generate realistic traffic. Any service that speaks OTLP and follows a handful of [conventions](#instrumenting-your-own-service) gets dashboards, SLOs and analytics without extra work.

## What's inside

| Layer | Component | Role |
|---|---|---|
| Instrumentation | OpenTelemetry Go SDK + `pkg/otelkit` | One-call bootstrap for traces, metrics, logs and business events |
| Pipeline | OpenTelemetry Collector (contrib) | Receives OTLP, enriches, redacts PII, tail-samples, derives service graph, fans out |
| Traces | Grafana Tempo | Trace storage and search (TraceQL) |
| Metrics | Prometheus (native OTLP receiver) | Metrics, exemplars, SLO recording and alerting rules |
| Logs | Grafana Loki (native OTLP ingestion) | Centralized structured logs, correlated by `trace_id` |
| Visualization | Grafana | Service KPIs, SLOs, runtime and pipeline dashboards, all provisioned as code |
| SLOs | Sloth-style SLO specs → Prometheus rules | Multi-window, multi-burn-rate alerts generated from YAML |
| Alerting | Alertmanager → `alert-sink` | Routing, grouping, and alerts recorded back as events |
| Analytics | ClickHouse + Apache Superset | Exploratory analysis over spans, logs and business events |
| Load and chaos | k6 + fault-injection endpoints | Reproducible traffic and incident scenarios |

## Architecture

```mermaid
flowchart LR
  subgraph workload["Workload (example: Go e-commerce)"]
    k6[k6 load generator] --> gw[gateway]
    gw --> orders
    orders --> payments
    orders --> inventory
    orders --> pg[(Postgres)]
  end

  workload -- OTLP traces / metrics / logs / events --> col[OTel Collector]

  col -- unsampled --> sg[servicegraph + spanmetrics]
  sg --> prom
  col -- tail-sampled traces --> tempo[Tempo]
  col -- metrics --> prom[Prometheus]
  col -- logs --> loki[Loki]
  col -- spans, logs, events --> ch[(ClickHouse)]

  prom -- SLO burn alerts --> am[Alertmanager] --> sink[alert-sink] -- alert events --> col

  prom & tempo & loki --> grafana[Grafana]
  ch --> superset[Superset]
```

Key correlations in Grafana:

- **Metrics → traces** through exemplars on latency histograms.
- **Traces → logs** through Tempo's `tracesToLogs` (same `trace_id` / `span_id`).
- **Logs → traces** through Loki derived fields on `trace_id`.
- **Traces → metrics** through the Tempo → Prometheus link (RED for the span's service and route).

## Quickstart

Requirements: Docker with Compose v2, `make`, about 6 GB of free RAM for the full profile (about 3 GB for `core`).

```bash
git clone https://github.com/<you>/observe-kit.git
cd observe-kit
cp .env.example .env

make up          # core: workload + collector + Prometheus + Tempo + Loki + Grafana + Alertmanager
make up-full     # core + analytics (ClickHouse + Superset)
make load        # start steady k6 traffic
make smoke       # end-to-end check that every signal arrives where it should
make down        # stop everything (add V=1 to also drop volumes)
```

| UI | URL | Credentials |
|---|---|---|
| Grafana | http://localhost:3000 | anonymous viewer, `admin` / see `.env` |
| Prometheus | http://localhost:9090 | — |
| Alertmanager | http://localhost:9093 | — |
| Superset | http://localhost:8088 | see `.env` |
| Demo API (gateway) | http://localhost:8080 | — |

## Guided tour: incident scenarios

Each scenario injects a fault, lets the stack detect it, and comes with a runbook so you can walk through the investigation.

| Command | What happens | Where to look |
|---|---|---|
| `make scenario-latency` | `payments` adds 400–900 ms to 30% of calls | Checkout latency SLO burns → alert → exemplar → slow trace → payments logs |
| `make scenario-errors` | Deploys `orders` as `service.version=v2` with a 5% error rate on one route | Availability SLO, Grafana deploy annotation, Superset *Release comparison* board |
| `make scenario-saturation` | `inventory` connection pool shrinks under a k6 spike | Saturation panels, DB client spans, service graph |
| `make scenario-reset` | Removes all injected faults | — |

Runbooks live in [`docs/runbooks/`](./docs/runbooks/), and every alert carries a `runbook_url` annotation.

## Dashboards

**Grafana** (provisioned from `config/grafana/dashboards/`):

- **Service overview**: RED metrics for every service, templated on `service_name`.
- **Service detail**: latency heatmap with exemplars, errors by route and status, dependency calls, live logs.
- **SLOs**: SLI vs objective, remaining error budget, burn rate by window, budget consumption over 30 days.
- **Service graph**: topology and edge latency/error derived from traces.
- **Go runtime**: goroutines, GC, heap, scheduler latency.
- **Pipeline health**: collector throughput, dropped/refused data, queue sizes, sampling ratio.

**Superset** (imported on first boot from `config/superset/dashboards/`):

- **Trace explorer**: latency percentiles and error rates sliced by any span attribute (route, customer tier, region, version).
- **Release comparison**: `v1` vs `v2` latency and error distributions.
- **Business funnel**: `checkout.started → order.placed → payment.succeeded` conversion over time, with drop-off by reason.
- **Incident analytics**: alerts fired, time to resolve, most frequently burning SLOs.

## Instrumenting your own service

observe-kit is not tied to the demo workload. To plug in any service:

1. **Export OTLP** to the collector: `OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4317` (gRPC) or `:4318` (HTTP). From inside the compose network use `http://otel-collector:4317`.
2. **Set resource attributes**: `service.name` (required), `service.version` and `deployment.environment.name`.
3. **Use the stable HTTP/RPC/DB semantic conventions.** Standard instrumentation libraries already do this. The dashboards rely on `http.server.request.duration`, `http.route` and `http.response.status_code`.
4. **Optional: declare SLOs.** Add a file to `slos/` and run `make slos`.
5. **Optional: emit business events.** Emit a log record with `event.name` (for example `order.placed`) plus attributes. It lands in ClickHouse and is queryable from Superset.

For Go services, `pkg/otelkit` does all of the above:

```go
shutdown, err := otelkit.Setup(ctx, otelkit.Config{
    ServiceName:    "orders",
    ServiceVersion: version, // injected at build time
})
if err != nil {
    log.Fatal(err)
}
defer shutdown(context.Background())

log := otelkit.Logger()                       // *slog.Logger, bridged to OTel logs, trace-correlated
mux.Handle("/orders", otelkit.HTTPHandler(h, "POST /orders"))

otelkit.Event(ctx, "order.placed",
    attribute.String("customer.tier", "gold"),
    attribute.Float64("order.amount", 42.50),
)
```

Every standard `OTEL_*` environment variable still applies and overrides `Config`.

## Project layout

```
observe-kit/
├── compose.yaml                # profiles: core, analytics, load
├── Makefile
├── .env.example
├── go.mod
├── pkg/otelkit/                # reusable OTel bootstrap for Go services
├── services/
│   ├── gateway/
│   ├── orders/
│   ├── payments/
│   ├── inventory/
│   └── alert-sink/             # Alertmanager webhook → OTel events
├── loadgen/k6/                 # traffic profiles and scenario scripts
├── slos/                       # SLO specs (source of truth)
├── config/
│   ├── otelcol/
│   ├── prometheus/             # incl. generated SLO rules
│   ├── alertmanager/
│   ├── tempo/
│   ├── loki/
│   ├── grafana/{provisioning,dashboards}/
│   ├── clickhouse/             # schema and materialized views for events
│   └── superset/               # image, bootstrap, dashboard exports
├── scripts/                    # smoke test, scenario toggles, annotations
└── docs/
    ├── architecture.md
    ├── adr/                    # architecture decision records
    └── runbooks/
```

## Design decisions (short version)

- **Vendor-neutral pipeline.** Everything goes through the OTel Collector, so any backend can be swapped without touching services.
- **Metrics are never sampled; traces are.** RED metrics and SLIs come from SDK histograms and from connectors placed *before* tail sampling, so SLOs stay exact while trace storage stays cheap.
- **Tail sampling** keeps 100% of error traces, 100% of slow traces, plus a probabilistic baseline.
- **SLOs as code.** YAML specs generate recording and multi-window, multi-burn-rate alerting rules, validated in CI with `promtool`.
- **Two tools, two jobs.** Grafana covers operational, low-latency, low-cardinality views. Superset covers exploratory, high-cardinality, product-level analysis on ClickHouse.
- **Business events are OTel log events**, so product analytics reuse the same pipeline, resource attributes and trace correlation as everything else.

Full rationale: [`PRODUCT_SPEC.md`](./PRODUCT_SPEC.md) and [`docs/adr/`](./docs/adr/).

## Roadmap

- Kubernetes deployment (Helm chart, OTel Operator auto-instrumentation)
- Continuous profiling (Pyroscope) linked from spans
- Polyglot workload to show cross-language context propagation
- Synthetic monitoring and real-user monitoring (browser SDK)

## License

MIT (TBD)
