package notifier_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel/log/noop"
	"go.opentelemetry.io/otel/propagation"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	"github.com/davicafu/observe-kit/internal/checkpoint"
	"github.com/davicafu/observe-kit/internal/envelope"
	"github.com/davicafu/observe-kit/internal/faults"
	"github.com/davicafu/observe-kit/internal/notifier"
)

// memStore is an in-memory notifier database. It fails the first failN calls.
type memStore struct {
	sent      []string // event IDs, one per notification written
	processed map[string]bool
	failN     int
}

func (s *memStore) Notify(_ context.Context, n notifier.Notification, dedup bool) (bool, error) {
	if s.failN > 0 {
		s.failN--
		return false, errors.New("smtp down")
	}
	if dedup && s.processed[n.EventID] {
		return false, nil
	}
	s.processed[n.EventID] = true
	s.sent = append(s.sent, n.EventID)
	return true, nil
}

// recCommitter records commits and how many notifications existed at each one.
type recCommitter struct {
	store        *memStore
	commits      int
	sentAtCommit []int
}

func (c *recCommitter) CommitMessages(_ context.Context, msgs ...kafka.Message) error {
	c.commits += len(msgs)
	c.sentAtCommit = append(c.sentAtCommit, len(c.store.sent))
	return nil
}

func newProcessor(mode notifier.Mode, store *memStore) (*notifier.Processor, *recCommitter) {
	return newProcessorWithFaults(mode, store, faults.New(notifier.FaultHandlerFail, notifier.FaultSlow))
}

func newProcessorWithFaults(mode notifier.Mode, store *memStore, f *faults.Set) (*notifier.Processor, *recCommitter) {
	c := &recCommitter{store: store}
	p := notifier.NewProcessor(notifier.Config{
		Mode:          mode,
		Store:         store,
		Committer:     c,
		Checkpoints:   checkpoint.New(noop.NewLoggerProvider()),
		Faults:        f,
		Propagator:    propagation.TraceContext{},
		Tracer:        tracenoop.NewTracerProvider().Tracer("test"),
		ConsumerGroup: "notifier",
		RetryDelay:    time.Millisecond,
		SlowDelay:     30 * time.Millisecond,
		Log:           slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	return p, c
}

func newStore() *memStore { return &memStore{processed: map[string]bool{}} }

func orderMessage(eventID string) kafka.Message {
	return kafka.Message{
		Topic: "order-events",
		Headers: envelope.Headers(context.Background(), propagation.TraceContext{}, envelope.Envelope{
			EventID: eventID, EventType: "order.created", Producer: "orders", OccurredAt: time.Now(),
		}),
		Value: []byte(`{"order_id":"o1","customer_id":"c1","amount_cents":500}`),
	}
}

func TestNaiveLosesEventWhenHandlerFails(t *testing.T) {
	// D2: the offset is committed before processing, so a failure is never retried.
	store := newStore()
	store.failN = 1
	p, c := newProcessor(notifier.ModeNaive, store)

	_ = p.Handle(context.Background(), orderMessage("e1"))

	if c.commits != 1 {
		t.Errorf("commits = %d, want 1", c.commits)
	}
	if len(store.sent) != 0 {
		t.Errorf("sent %v, want nothing", store.sent)
	}
}

func TestNaiveProcessesDuplicateTwice(t *testing.T) {
	store := newStore()
	p, _ := newProcessor(notifier.ModeNaive, store)

	for range 2 {
		if err := p.Handle(context.Background(), orderMessage("e1")); err != nil {
			t.Fatalf("Handle: %v", err)
		}
	}

	if len(store.sent) != 2 {
		t.Errorf("sent %v, want [e1 e1]", store.sent)
	}
}

func TestSafeProcessesDuplicateOnce(t *testing.T) {
	store := newStore()
	p, c := newProcessor(notifier.ModeSafe, store)

	for range 2 {
		if err := p.Handle(context.Background(), orderMessage("e1")); err != nil {
			t.Fatalf("Handle: %v", err)
		}
	}

	if len(store.sent) != 1 {
		t.Errorf("sent %v, want [e1]", store.sent)
	}
	if c.commits != 2 {
		t.Errorf("commits = %d, want 2 (the duplicate is committed too)", c.commits)
	}
}

func TestSafeRetriesAndCommitsOnlyAfterSuccess(t *testing.T) {
	store := newStore()
	store.failN = 2
	p, c := newProcessor(notifier.ModeSafe, store)

	if err := p.Handle(context.Background(), orderMessage("e1")); err != nil {
		t.Fatalf("Handle: %v", err)
	}

	if len(store.sent) != 1 {
		t.Errorf("sent %v, want [e1]", store.sent)
	}
	if c.commits != 1 || c.sentAtCommit[0] != 1 {
		t.Errorf("commits = %d with %v notifications at commit time, want 1 commit after the notification", c.commits, c.sentAtCommit)
	}
}

func TestSafeDoesNotCommitWhenStoppedWhileRetrying(t *testing.T) {
	store := newStore()
	store.failN = 1 << 30
	p, c := newProcessor(notifier.ModeSafe, store)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	if err := p.Handle(ctx, orderMessage("e1")); err == nil {
		t.Fatal("Handle returned nil, want the context error")
	}

	if c.commits != 0 {
		t.Errorf("commits = %d, want 0: the event must be redelivered", c.commits)
	}
}

func TestSafeDiscardsMessageWithoutEventID(t *testing.T) {
	store := newStore()
	p, c := newProcessor(notifier.ModeSafe, store)
	msg := orderMessage("e1")
	msg.Headers = nil

	if err := p.Handle(context.Background(), msg); err != nil {
		t.Fatalf("Handle: %v", err)
	}

	if len(store.sent) != 0 || c.commits != 1 {
		t.Errorf("sent %v, commits %d; want nothing sent and the poison message committed", store.sent, c.commits)
	}
}

func TestSafeHandlerFaultIsRetried(t *testing.T) {
	store := newStore()
	f := faults.New(notifier.FaultHandlerFail)
	p, c := newProcessorWithFaults(notifier.ModeSafe, store, f)
	if err := f.Set(notifier.FaultHandlerFail, 1); err != nil {
		t.Fatal(err)
	}
	go func() {
		time.Sleep(10 * time.Millisecond)
		_ = f.Set(notifier.FaultHandlerFail, 0)
	}()

	if err := p.Handle(context.Background(), orderMessage("e1")); err != nil {
		t.Fatalf("Handle: %v", err)
	}

	if len(store.sent) != 1 || c.commits != 1 {
		t.Errorf("sent %v, commits %d; want the event processed once the fault clears", store.sent, c.commits)
	}
}

func TestSlowFaultDelaysProcessing(t *testing.T) {
	store := newStore()
	f := faults.New(notifier.FaultHandlerFail, notifier.FaultSlow)
	p, c := newProcessorWithFaults(notifier.ModeSafe, store, f)
	if err := f.Set(notifier.FaultSlow, 1); err != nil {
		t.Fatal(err)
	}

	start := time.Now()
	if err := p.Handle(context.Background(), orderMessage("e1")); err != nil {
		t.Fatalf("Handle: %v", err)
	}

	if d := time.Since(start); d < 30*time.Millisecond {
		t.Errorf("Handle took %v, want at least the 30ms slow delay", d)
	}
	if len(store.sent) != 1 || c.commits != 1 {
		t.Errorf("sent %v, commits %d; want the event processed once, late", store.sent, c.commits)
	}
}
