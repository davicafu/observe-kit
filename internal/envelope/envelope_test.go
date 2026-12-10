package envelope_test

import (
	"context"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"

	"github.com/davicafu/observe-kit/internal/envelope"
)

func TestHeadersRoundTripKeepsFieldsAndTrace(t *testing.T) {
	prop := propagation.TraceContext{}
	ctx, span := sdktrace.NewTracerProvider().Tracer("test").Start(context.Background(), "produce")
	defer span.End()

	want := envelope.Envelope{
		EventID:    "0193f6a4-7b1c-7cde-8f00-000000000001",
		EventType:  "order.created",
		Producer:   "orders",
		OccurredAt: time.Date(2026, 11, 19, 10, 0, 0, 0, time.UTC),
	}

	headers := envelope.Headers(ctx, prop, want)

	gotCtx, got, err := envelope.Parse(context.Background(), prop, headers)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if got != want {
		t.Errorf("envelope = %+v, want %+v", got, want)
	}
	if gotTrace := trace.SpanContextFromContext(gotCtx).TraceID(); gotTrace != span.SpanContext().TraceID() {
		t.Errorf("trace id = %s, want %s", gotTrace, span.SpanContext().TraceID())
	}
}

func TestParseRejectsMessageWithoutEventID(t *testing.T) {
	headers := []kafka.Header{{Key: "event_type", Value: []byte("order.created")}}

	if _, _, err := envelope.Parse(context.Background(), propagation.TraceContext{}, headers); err == nil {
		t.Fatal("Parse accepted a message without event_id")
	}
}
