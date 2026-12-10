# Feature: M2 — All anomalies and SLOs

Objective: every §8.2 rule and §10 scenario, audit SLOs with alerts and runbooks, and from any anomaly an engineer reaches the event's trace and logs in Grafana.
Branch: `feat/m2-anomalies-slos` (from `feat/m1-one-event`) · Delivery: one work-unit commit per task on the branch; push and PRs are the user's call · Test runner: `go test ./...` plus `make smoke` and `make scenario-*` against the compose stack.

## Specs

- **S1** — Scope (`PRODUCT_SPEC.md` §14, M2): "`notifier`, remaining rules, fault scenarios, audit SLOs, alerts, runbooks. Correlation of the three signals around each anomaly: a link from every anomaly to its trace, RED metrics derived from spans (collector `spanmetrics` → Prometheus), and application logs exported through OTel with their `trace_id` into ClickHouse (no separate log backend)". Exit: "Every scenario passes in CI; from any anomaly an engineer reaches the event's trace and logs in Grafana".
- **S2** — Correlation: application logs (slog) exported through OTel with `trace_id` into `otel.otel_logs`; from an anomaly, one click reaches the event's lifecycle, trace and logs (§13: "in 3 clicks or fewer").
- **S3** — Remaining rules of §8.2: `stuck_in_outbox`, `lost_before_broker`, `lost_in_consumer`, `late`, `out_of_order`, `unidentified`, `discarded`. "Grace windows and thresholds are configuration, not code."
- **S4** — Scenarios of §10: `make scenario-slow-consumer` (`late`, freshness SLO burn), `make scenario-poison` (`discarded`), `make scenario-broker-down` (`stuck_in_outbox`, then recovery with no loss), `make scenario-reset`. Each asserts its expected anomaly **and** that no other anomaly appears (§11.1).
- **S5** — SLOs (§9): completeness 99.9 %, freshness 99 % within 30 s; alerts on anomaly counts and burn rate, each with a runbook in `docs/runbooks/`; a clearly labeled short-window demo mode.
- **S6** — RED metrics from spans: collector `spanmetrics` → Prometheus, one Grafana panel. Must stay within the 4 GB Docker VM.
- **S7** — CI (§11.1): `go vet`, `golangci-lint`, `go test ./...`; config validation; end-to-end `compose up`, `make smoke`, every scenario.

## Tasks

| ID | Specs | Route | Status | Evidence |
|---|---|---|---|---|
| T1 | S2 | inline | done | slog bridged to OTel (`otelslog` + `slog.NewMultiHandler`, stdout kept); on the stack one order yields `order created` and `notification sent` in `otel_logs` with the event's trace next to its 4 checkpoints. New dashboard `observe-kit-event` (lifecycle, anomalies, trace view from `otel_traces`, checkpoints and logs); the anomalies table links `event_id` to it (1 click). All 4 panel queries and the `trace_id` variable return data through `/api/ds/query`; renders in headless Chromium with no page errors. Not yet verified: clicking the link from the anomalies table, and the panels for an event with anomalies |
| T2 | S3 | inline | todo | |
| T3 | S4 | inline | todo | |
| T4 | S5 | inline | todo | |
| T5 | S6 | inline | todo | |
| T6 | S7 | inline | todo | |

Route evidence: no writer trigger. Tasks build on each other (scenarios need the rules, alerts need both), so they are not parallel units.

## Log

- **L1** (2026-12-10) User, after M1 was committed and the dashboard showed the scenario anomalies: "si, ahroa si que aparecen" → asked whether to start M2 → "sid ale".
- Decisions taken by default (2026-12-10): traces stay in ClickHouse (`otel_traces`) and are shown with the ClickHouse plugin's trace view, so no Tempo (§11.2 still mentions Tempo; to be updated). Order of tasks: correlation first, because it is the M2 exit criterion and makes every later scenario easier to debug.
- T1 (2026-12-10): OTel modules moved 1.47 → 1.48 (required by `otelslog` v0.21.1). Grafana did not pick up a new dashboard file in the bind mount until `docker compose restart grafana`; `make up` does not restart it, so dashboard changes need that restart (to document in README).
- Next: T2, remaining rules.
