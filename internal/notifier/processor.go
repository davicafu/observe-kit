// Package notifier is the reference consumer: it reads order events and
// writes one notification per order (PRODUCT_SPEC.md §7.4).
package notifier

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/davicafu/observe-kit/internal/checkpoint"
	"github.com/davicafu/observe-kit/internal/envelope"
	"github.com/davicafu/observe-kit/internal/faults"
)

// FaultHandlerFail makes the handler fail, as if the notification provider were down (D2 in naive mode).
const FaultHandlerFail = "handler_fail"

// FaultSlow delays each event by Config.SlowDelay before its side effect, as if
// the notification provider were slow (the slow-consumer scenario).
const FaultSlow = "slow"

// Mode selects the delivery semantics of the consumer.
type Mode string

const (
	// ModeNaive commits the offset before processing, which is what kafka-go
	// ReadMessage does with a GroupID, and does not deduplicate (D2).
	ModeNaive Mode = "naive"
	// ModeSafe deduplicates by event_id in the side-effect transaction, retries
	// with backoff, commits only after success and discards poison messages.
	ModeSafe Mode = "safe"
)

const maxRetryDelay = 5 * time.Second

var errHandlerFault = errors.New("fault: handler failed")

// Notification is the side effect of one order event.
type Notification struct {
	EventID    string
	OrderID    string `json:"order_id"`
	CustomerID string `json:"customer_id"`
}

type store interface {
	// Notify writes n. With dedup it writes nothing and returns false when
	// n.EventID was already processed.
	Notify(ctx context.Context, n Notification, dedup bool) (bool, error)
}

type committer interface {
	CommitMessages(ctx context.Context, msgs ...kafka.Message) error
}

// Config wires a Processor.
type Config struct {
	Mode          Mode
	Store         store
	Committer     committer
	Checkpoints   *checkpoint.Emitter
	Faults        *faults.Set
	Propagator    propagation.TextMapPropagator
	Tracer        trace.Tracer
	ConsumerGroup string
	// RetryDelay is the first backoff delay in safe mode; it doubles up to 5 s.
	RetryDelay time.Duration
	// SlowDelay is how long FaultSlow holds each event.
	SlowDelay time.Duration
	Log       *slog.Logger
}

// Processor handles one Kafka message at a time and owns its offset commit.
type Processor struct{ Config }

func NewProcessor(c Config) *Processor { return &Processor{c} }

// Handle processes msg and commits its offset according to the mode. It
// returns an error only when the offset was not committed, so the caller
// must stop and let the group redeliver.
func (p *Processor) Handle(ctx context.Context, msg kafka.Message) error {
	ctx, env, envErr := envelope.Parse(ctx, p.Propagator, msg.Headers)
	ctx, span := p.Tracer.Start(ctx, "process "+msg.Topic, trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(
			attribute.String("messaging.system", "kafka"),
			attribute.String("messaging.operation.type", "process"),
			attribute.String("messaging.destination.name", msg.Topic),
			attribute.String("messaging.consumer.group.name", p.ConsumerGroup),
			attribute.String("messaging.message.id", env.EventID),
		))
	defer span.End()

	pt := checkpoint.Point{
		EventID: env.EventID, EventType: env.EventType, Topic: msg.Topic,
		Kafka: &checkpoint.KafkaPosition{Partition: msg.Partition, Offset: msg.Offset, ConsumerGroup: p.ConsumerGroup},
	}
	p.Checkpoints.Emit(ctx, checkpoint.Consumed, pt)

	if p.Mode == ModeNaive {
		return p.handleNaive(ctx, span, msg, pt, envErr)
	}
	return p.handleSafe(ctx, span, msg, pt, envErr)
}

func (p *Processor) handleNaive(ctx context.Context, span trace.Span, msg kafka.Message, pt checkpoint.Point, envErr error) error {
	if err := p.Committer.CommitMessages(ctx, msg); err != nil {
		return fmt.Errorf("commit: %w", err)
	}
	err := envErr
	if err == nil {
		err = p.process(ctx, msg, pt, false)
	}
	if err != nil {
		// The offset is already committed: this event is lost (D2).
		p.fail(ctx, span, pt, err)
	}
	return nil
}

func (p *Processor) handleSafe(ctx context.Context, span trace.Span, msg kafka.Message, pt checkpoint.Point, envErr error) error {
	if envErr != nil {
		return p.discard(ctx, span, msg, pt, "invalid envelope: "+envErr.Error())
	}
	var n Notification
	if err := json.Unmarshal(msg.Value, &n); err != nil {
		return p.discard(ctx, span, msg, pt, "invalid payload: "+err.Error())
	}

	delay := p.RetryDelay
	for {
		err := p.process(ctx, msg, pt, true)
		if err == nil {
			break
		}
		p.fail(ctx, span, pt, err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
		delay = min(delay*2, maxRetryDelay)
	}
	if err := p.Committer.CommitMessages(ctx, msg); err != nil {
		// Redelivery is harmless: the dedup table makes it a no-op.
		return fmt.Errorf("commit: %w", err)
	}
	return nil
}

// process runs the side effect and emits processed when it wrote something.
func (p *Processor) process(ctx context.Context, msg kafka.Message, pt checkpoint.Point, dedup bool) error {
	var n Notification
	if err := json.Unmarshal(msg.Value, &n); err != nil {
		return fmt.Errorf("invalid payload: %w", err)
	}
	n.EventID = pt.EventID
	if p.Faults.Fire(FaultSlow) {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(p.SlowDelay):
		}
	}
	if p.Faults.Fire(FaultHandlerFail) {
		return errHandlerFault
	}
	written, err := p.Store.Notify(ctx, n, dedup)
	if err != nil {
		return err
	}
	if written {
		p.Checkpoints.Emit(ctx, checkpoint.Processed, pt)
		p.Log.InfoContext(ctx, "notification sent", "event_id", pt.EventID, "order_id", n.OrderID)
	} else {
		p.Log.InfoContext(ctx, "duplicate skipped", "event_id", pt.EventID)
	}
	return nil
}

func (p *Processor) fail(ctx context.Context, span trace.Span, pt checkpoint.Point, err error) {
	span.RecordError(err)
	span.SetStatus(codes.Error, err.Error())
	pt.Reason = err.Error()
	p.Checkpoints.Emit(ctx, checkpoint.Failed, pt)
	p.Log.WarnContext(ctx, "processing failed", "event_id", pt.EventID, "error", err)
}

func (p *Processor) discard(ctx context.Context, span trace.Span, msg kafka.Message, pt checkpoint.Point, reason string) error {
	span.SetStatus(codes.Error, reason)
	pt.Reason = reason
	p.Checkpoints.Emit(ctx, checkpoint.Discarded, pt)
	p.Log.WarnContext(ctx, "message discarded", "event_id", pt.EventID, "reason", reason)
	if err := p.Committer.CommitMessages(ctx, msg); err != nil {
		return fmt.Errorf("commit: %w", err)
	}
	return nil
}
