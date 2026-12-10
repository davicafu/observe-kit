// Package orders is the reference producer: it stores an order and its outbox
// row in one transaction, and a relay publishes the outbox to Kafka.
package orders

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"

	"github.com/davicafu/observe-kit/internal/checkpoint"
	"github.com/davicafu/observe-kit/internal/faults"
)

// FaultMarkFail makes the relay skip marking an outbox row after publishing it,
// as if the database had failed at that moment (defect D1).
const FaultMarkFail = "mark_fail"

// Event is one outbox row.
type Event struct {
	ID          string
	AggregateID string
	Type        string
	Payload     []byte
	// Traceparent is the W3C trace context of the request that created the event.
	Traceparent string
	CreatedAt   time.Time
}

type outboxStore interface {
	FetchPending(ctx context.Context, limit int) ([]Event, error)
	MarkPublished(ctx context.Context, id string) error
}

type publisher interface {
	Publish(ctx context.Context, e Event) error
}

// Relay publishes pending outbox rows. It publishes first and marks second,
// so delivery is at-least-once: a failed mark republishes the event (D1).
type Relay struct {
	store  outboxStore
	pub    publisher
	cp     *checkpoint.Emitter
	faults *faults.Set
	log    *slog.Logger
	topic  string
	batch  int
}

func NewRelay(store outboxStore, pub publisher, cp *checkpoint.Emitter, f *faults.Set, topic string, log *slog.Logger) *Relay {
	return &Relay{store: store, pub: pub, cp: cp, faults: f, topic: topic, log: log, batch: 100}
}

// Run polls the outbox every interval until ctx is cancelled.
func (r *Relay) Run(ctx context.Context, interval time.Duration) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := r.RunOnce(ctx); err != nil && ctx.Err() == nil {
				r.log.Warn("relay batch stopped", "error", err)
			}
		}
	}
}

// RunOnce publishes one batch of pending events in creation order. It stops at
// the first publish error so a later event never overtakes an earlier one.
func (r *Relay) RunOnce(ctx context.Context) error {
	events, err := r.store.FetchPending(ctx, r.batch)
	if err != nil {
		return fmt.Errorf("fetch pending: %w", err)
	}
	for _, e := range events {
		if err := r.pub.Publish(ctx, e); err != nil {
			return fmt.Errorf("publish %s: %w", e.ID, err)
		}
		// Emit and log within the event's own trace so both link to it.
		evCtx := otel.GetTextMapPropagator().Extract(ctx, propagation.MapCarrier{"traceparent": e.Traceparent})
		r.cp.Emit(evCtx, checkpoint.Published, checkpoint.Point{EventID: e.ID, EventType: e.Type, Topic: r.topic})

		if r.faults.Fire(FaultMarkFail) {
			r.log.WarnContext(evCtx, "fault: outbox row not marked after publish", "event_id", e.ID)
			continue
		}
		if err := r.store.MarkPublished(ctx, e.ID); err != nil {
			// The event stays pending and is published again: at-least-once.
			r.log.WarnContext(evCtx, "mark published failed", "event_id", e.ID, "error", err)
		}
	}
	return nil
}
