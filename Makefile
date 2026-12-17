.PHONY: build up down ps logs test smoke scenario-mark-fails scenario-handler-fails scenario-slow-consumer scenario-poison scenario-broker-down scenario-telemetry-loss scenario-reset load observer-reset slo-demo slo-normal

COMPOSE := docker compose

.env:
	cp .env.example .env
	@echo "Created .env from .env.example. Change the passwords before sharing the stack."

SERVICES := orders notifier

## build: cross-compile the service binaries for the Linux containers (host arch)
build:
	@for s in $(SERVICES); do \
		GOOS=linux CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o bin/$$s ./cmd/$$s || exit 1; \
	done

## up: build, start the lab stack and wait until every service is healthy
up: .env build
	$(COMPOSE) up -d --build --wait

## down: stop the stack (V=1 also removes the data volumes)
down:
	$(COMPOSE) down $(if $(V),-v,)

## ps: show service status
ps:
	$(COMPOSE) ps

## logs: follow logs (S=<service> for one service)
logs:
	$(COMPOSE) logs -f $(S)

## test: run Go unit tests
test:
	go test ./...

## smoke: end-to-end check on the running stack (~2 min)
smoke:
	./scripts/smoke.sh

## scenario-mark-fails: D1, the relay fails to mark the outbox row (NOTIFIER_MODE picks the expectation)
scenario-mark-fails:
	./scripts/scenario.sh mark-fails

## scenario-handler-fails: D2, the consumer handler fails
scenario-handler-fails:
	./scripts/scenario.sh handler-fails

## scenario-slow-consumer: notifier holds each event 40 s (late)
scenario-slow-consumer:
	./scripts/scenario.sh slow-consumer

## scenario-poison: a message whose payload is not JSON (discarded in safe mode)
scenario-poison:
	./scripts/scenario.sh poison

## scenario-broker-down: Kafka stops until the event is reported stuck_in_outbox, then recovers with no loss
scenario-broker-down:
	./scripts/scenario.sh broker-down

## scenario-telemetry-loss: the collector is down past the SDK retries; delivery works, checkpoints are lost (missing_checkpoint)
scenario-telemetry-loss:
	./scripts/scenario.sh telemetry-loss

## scenario-reset: turn every fault off and make sure Kafka runs
scenario-reset:
	./scripts/scenario.sh reset

## load: steady load with no faults must raise zero anomalies (D=seconds, default 1800; R=orders/s, default 2)
load:
	./scripts/load.sh $(or $(D),1800) $(or $(R),2)

## observer-reset: recreate ClickHouse's Kafka consumer when "Broker observer stalled" fires
observer-reset:
	bash -c '. scripts/lib.sh; ch "DETACH TABLE audit.kafka_order_events"; ch "ATTACH TABLE audit.kafka_order_events"'

## slo-demo: DEMO MODE, short burn-rate windows (10 min / 3 min) so SLO alerts fire within minutes
slo-demo:
	./scripts/settings.sh slo_long_window_seconds 600 slo_short_window_seconds 180

## slo-normal: default burn-rate windows (1 h / 5 min)
slo-normal:
	./scripts/settings.sh slo_long_window_seconds 3600 slo_short_window_seconds 300
