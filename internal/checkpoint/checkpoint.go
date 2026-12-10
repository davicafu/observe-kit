// Package checkpoint emits the lifecycle checkpoints of the audit contract
// (PRODUCT_SPEC.md §6.2) as OTel log events. They are never sampled.
package checkpoint

import (
	"context"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/log"
)

// Checkpoint event names.
const (
	Committed = "audit.event.committed"
	Published = "audit.event.published"
	Consumed  = "audit.event.consumed"
	Processed = "audit.event.processed"
	Failed    = "audit.event.failed"
	Discarded = "audit.event.discarded"
)

// Point describes the event a checkpoint refers to. Kafka is nil before the
// event reaches the broker.
type Point struct {
	EventID   string
	EventType string
	Topic     string
	Kafka     *KafkaPosition
	// Reason explains failed and discarded checkpoints.
	Reason string
}

// KafkaPosition is where a consumer read the event.
type KafkaPosition struct {
	Partition     int
	Offset        int64
	ConsumerGroup string
}

// Emitter writes checkpoints through an OTel logger.
type Emitter struct {
	logger log.Logger
}

func New(lp log.LoggerProvider) *Emitter {
	return &Emitter{logger: lp.Logger("github.com/davicafu/observe-kit/checkpoint")}
}

// Emit records that p reached the lifecycle state name. Attribute keys follow
// the OTel messaging semantic conventions (semconv v1.43.0, development status).
func (e *Emitter) Emit(ctx context.Context, name string, p Point) {
	var r log.Record
	r.SetEventName(name)
	r.SetTimestamp(time.Now())
	r.SetSeverity(log.SeverityInfo)
	if name == Failed {
		r.SetSeverity(log.SeverityWarn)
	}
	r.AddAttributes(
		attribute.String("messaging.system", "kafka"),
		attribute.String("messaging.message.id", p.EventID),
		attribute.String("event_type", p.EventType),
	)
	if p.Topic != "" {
		r.AddAttributes(attribute.String("messaging.destination.name", p.Topic))
	}
	if k := p.Kafka; k != nil {
		r.AddAttributes(
			attribute.Int("messaging.destination.partition.id", k.Partition),
			attribute.Int64("messaging.kafka.offset", k.Offset),
			attribute.String("messaging.consumer.group.name", k.ConsumerGroup),
		)
	}
	if p.Reason != "" {
		r.AddAttributes(attribute.String("audit.reason", p.Reason))
	}
	e.logger.Emit(ctx, r)
}
