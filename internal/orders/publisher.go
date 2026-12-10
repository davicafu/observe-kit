package orders

import (
	"context"

	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/davicafu/observe-kit/internal/envelope"
)

// KafkaPublisher writes outbox events to Kafka with the contract envelope.
type KafkaPublisher struct {
	w        *kafka.Writer
	producer string
	prop     propagation.TextMapPropagator
	tracer   trace.Tracer
}

func NewKafkaPublisher(w *kafka.Writer, producer string, prop propagation.TextMapPropagator, tracer trace.Tracer) *KafkaPublisher {
	return &KafkaPublisher{w: w, producer: producer, prop: prop, tracer: tracer}
}

// Publish continues the trace of the request that created the event, so one
// trace spans HTTP request → outbox → Kafka → consumer.
func (p *KafkaPublisher) Publish(ctx context.Context, e Event) error {
	ctx = p.prop.Extract(ctx, propagation.MapCarrier{"traceparent": e.Traceparent})
	ctx, span := p.tracer.Start(ctx, "send "+p.w.Topic,
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(
			attribute.String("messaging.system", "kafka"),
			attribute.String("messaging.operation.type", "send"),
			attribute.String("messaging.destination.name", p.w.Topic),
			attribute.String("messaging.message.id", e.ID),
		))
	defer span.End()

	err := p.w.WriteMessages(ctx, kafka.Message{
		Key:   []byte(e.AggregateID),
		Value: e.Payload,
		Headers: envelope.Headers(ctx, p.prop, envelope.Envelope{
			EventID: e.ID, EventType: e.Type, Producer: p.producer, OccurredAt: e.CreatedAt,
		}),
	})
	if err != nil {
		span.RecordError(err)
	}
	return err
}
