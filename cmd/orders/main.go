// Command orders is the reference producer of observe-kit (PRODUCT_SPEC.md §7.4).
package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"

	"github.com/davicafu/observe-kit/internal/checkpoint"
	"github.com/davicafu/observe-kit/internal/faults"
	"github.com/davicafu/observe-kit/internal/orders"
	"github.com/davicafu/observe-kit/internal/serve"
	"github.com/davicafu/observe-kit/internal/telemetry"
)

const service = "orders"

func main() {
	log := telemetry.NewLogger(service)
	if err := run(log); err != nil {
		log.Error("orders stopped", "error", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	shutdownTelemetry, err := telemetry.Setup(ctx, service)
	if err != nil {
		return err
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = shutdownTelemetry(ctx)
	}()

	db, err := pgxpool.New(ctx, mustEnv("DATABASE_URL"))
	if err != nil {
		return err
	}
	defer db.Close()
	store := orders.NewStore(db)
	if err := store.Migrate(ctx); err != nil {
		return err
	}

	topic := env("ORDER_EVENTS_TOPIC", "order-events")
	writer := &kafka.Writer{
		Addr:         kafka.TCP(strings.Split(mustEnv("KAFKA_BROKERS"), ",")...),
		Topic:        topic,
		Balancer:     &kafka.Hash{}, // same order → same partition
		RequiredAcks: kafka.RequireAll,
		BatchTimeout: 10 * time.Millisecond, // the default 1 s batching would delay every event
	}
	defer func() {
		// Close flushes pending writes; a failure here can lose events not yet marked.
		if err := writer.Close(); err != nil {
			log.Warn("closing kafka writer", "error", err)
		}
	}()

	prop := otel.GetTextMapPropagator()
	tracer := otel.Tracer(service)
	cp := checkpoint.New(otel.GetLoggerProvider())
	fs := faults.New(orders.FaultMarkFail)

	relay := orders.NewRelay(store, orders.NewKafkaPublisher(writer, service, prop, tracer), cp, fs, topic, log)
	go relay.Run(ctx, 500*time.Millisecond)

	api := http.NewServeMux()
	api.Handle("POST /orders", orders.CreateOrderHandler(store, cp, prop, tracer, topic, log))
	api.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })

	// The admin server is a separate port that compose never publishes to the host.
	admin := http.NewServeMux()
	admin.Handle("/admin/faults", fs.Handler())

	return serve.Run(ctx, log, map[string]http.Handler{
		env("HTTP_ADDR", ":8080"):  api,
		env("ADMIN_ADDR", ":8081"): admin,
	})
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func mustEnv(key string) string {
	v := os.Getenv(key)
	if v == "" {
		slog.Error("missing required environment variable", "key", key)
		os.Exit(1)
	}
	return v
}
