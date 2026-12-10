// Command notifier is the reference consumer of observe-kit (PRODUCT_SPEC.md §7.4).
package main

import (
	"context"
	"fmt"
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
	"github.com/davicafu/observe-kit/internal/notifier"
	"github.com/davicafu/observe-kit/internal/serve"
	"github.com/davicafu/observe-kit/internal/telemetry"
)

const service = "notifier"

func main() {
	log := telemetry.NewLogger(service)
	if err := run(log); err != nil {
		log.Error("notifier stopped", "error", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	mode := notifier.Mode(env("NOTIFIER_MODE", string(notifier.ModeNaive)))
	if mode != notifier.ModeNaive && mode != notifier.ModeSafe {
		return fmt.Errorf("NOTIFIER_MODE must be %q or %q, got %q", notifier.ModeNaive, notifier.ModeSafe, mode)
	}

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
	store := notifier.NewStore(db)
	if err := store.Migrate(ctx); err != nil {
		return err
	}

	group := env("CONSUMER_GROUP", service)
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: strings.Split(mustEnv("KAFKA_BROKERS"), ","),
		GroupID: group,
		Topic:   env("ORDER_EVENTS_TOPIC", "order-events"),
		MaxWait: 500 * time.Millisecond,
		// CommitInterval 0 (default): CommitMessages is synchronous.
	})
	defer func() {
		if err := reader.Close(); err != nil {
			log.Warn("closing kafka reader", "error", err)
		}
	}()

	fs := faults.New(notifier.FaultHandlerFail, notifier.FaultSlow)
	p := notifier.NewProcessor(notifier.Config{
		Mode:          mode,
		Store:         store,
		Committer:     reader,
		Checkpoints:   checkpoint.New(otel.GetLoggerProvider()),
		Faults:        fs,
		Propagator:    otel.GetTextMapPropagator(),
		Tracer:        otel.Tracer(service),
		ConsumerGroup: group,
		RetryDelay:    100 * time.Millisecond,
		// Above the 30 s freshness threshold, so a slow event is reported late.
		SlowDelay: 40 * time.Second,
		Log:       log,
	})
	log.Info("consuming", "mode", mode, "group", group)

	consumeErr := make(chan error, 1)
	go func() {
		for {
			msg, err := reader.FetchMessage(ctx)
			if err != nil {
				consumeErr <- err
				return
			}
			if err := p.Handle(ctx, msg); err != nil {
				consumeErr <- err
				return
			}
		}
	}()

	health := http.NewServeMux()
	health.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	admin := http.NewServeMux()
	admin.Handle("/admin/faults", fs.Handler())

	srvCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	srvErr := make(chan error, 1)
	go func() {
		srvErr <- serve.Run(srvCtx, log, map[string]http.Handler{
			env("HTTP_ADDR", ":8080"):  health,
			env("ADMIN_ADDR", ":8081"): admin,
		})
	}()

	select {
	case err = <-consumeErr:
		if ctx.Err() != nil {
			err = nil // shutdown
		}
	case err = <-srvErr:
	}
	cancel()
	return err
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
