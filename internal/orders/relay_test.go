package orders_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"

	"go.opentelemetry.io/otel/log/noop"

	"github.com/davicafu/observe-kit/internal/checkpoint"
	"github.com/davicafu/observe-kit/internal/faults"
	"github.com/davicafu/observe-kit/internal/orders"
)

// memStore is an in-memory outbox.
type memStore struct {
	events    []orders.Event
	published map[string]bool
}

func (s *memStore) FetchPending(_ context.Context, limit int) ([]orders.Event, error) {
	var out []orders.Event
	for _, e := range s.events {
		if !s.published[e.ID] && len(out) < limit {
			out = append(out, e)
		}
	}
	return out, nil
}

func (s *memStore) MarkPublished(_ context.Context, id string) error {
	s.published[id] = true
	return nil
}

// recPublisher records published event IDs and fails for IDs in failFor.
type recPublisher struct {
	sent    []string
	failFor map[string]bool
}

func (p *recPublisher) Publish(_ context.Context, e orders.Event) error {
	if p.failFor[e.ID] {
		return errors.New("broker unavailable")
	}
	p.sent = append(p.sent, e.ID)
	return nil
}

func newRelay(store *memStore, pub *recPublisher, f *faults.Set) *orders.Relay {
	cp := checkpoint.New(noop.NewLoggerProvider())
	return orders.NewRelay(store, pub, cp, f, "order-events", slog.New(slog.NewTextHandler(io.Discard, nil)))
}

func newStore(ids ...string) *memStore {
	s := &memStore{published: map[string]bool{}}
	for _, id := range ids {
		s.events = append(s.events, orders.Event{ID: id, Type: "order.created"})
	}
	return s
}

func TestRelayPublishesEachPendingEventOnce(t *testing.T) {
	store, pub := newStore("e1", "e2"), &recPublisher{}
	relay := newRelay(store, pub, faults.New(orders.FaultMarkFail))

	for range 2 {
		if err := relay.RunOnce(context.Background()); err != nil {
			t.Fatalf("RunOnce: %v", err)
		}
	}

	if got := pub.sent; len(got) != 2 || got[0] != "e1" || got[1] != "e2" {
		t.Errorf("published %v, want [e1 e2]", got)
	}
}

func TestRelayRepublishesWhenMarkFails(t *testing.T) {
	// D1: the relay publishes, then marks. A failed mark leaves the row pending,
	// so the next poll publishes the same event again.
	store, pub := newStore("e1"), &recPublisher{}
	f := faults.New(orders.FaultMarkFail)
	if err := f.Set(orders.FaultMarkFail, 1); err != nil {
		t.Fatal(err)
	}
	relay := newRelay(store, pub, f)

	for range 2 {
		if err := relay.RunOnce(context.Background()); err != nil {
			t.Fatalf("RunOnce: %v", err)
		}
	}

	if got := pub.sent; len(got) != 2 || got[0] != "e1" || got[1] != "e1" {
		t.Errorf("published %v, want [e1 e1]", got)
	}
}

func TestRelayStopsBatchWhenPublishFails(t *testing.T) {
	// Stopping keeps per-batch order: e2 must not overtake an unpublished e1.
	store, pub := newStore("e1", "e2"), &recPublisher{failFor: map[string]bool{"e1": true}}
	relay := newRelay(store, pub, faults.New(orders.FaultMarkFail))

	if err := relay.RunOnce(context.Background()); err == nil {
		t.Fatal("RunOnce returned nil, want the publish error")
	}

	if len(pub.sent) != 0 {
		t.Errorf("published %v, want nothing", pub.sent)
	}
	if store.published["e1"] {
		t.Error("e1 marked as published although the broker rejected it")
	}
}
