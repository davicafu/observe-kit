// Package envelope implements the message envelope of the audit contract
// (PRODUCT_SPEC.md §6.1): the Kafka headers every audited message carries.
package envelope

import (
	"context"
	"errors"
	"time"

	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel/propagation"
)

// Header names of the contract.
const (
	HeaderEventID    = "event_id"
	HeaderEventType  = "event_type"
	HeaderProducer   = "producer"
	HeaderOccurredAt = "occurred_at"
)

// ErrNoEventID marks a message that cannot be reconciled (anomaly "unidentified").
var ErrNoEventID = errors.New("envelope: message has no event_id header")

// Envelope is the identity of an event on the wire.
type Envelope struct {
	EventID    string
	EventType  string
	Producer   string
	OccurredAt time.Time
}

// Headers returns the contract headers for e, plus the trace context found in ctx.
func Headers(ctx context.Context, prop propagation.TextMapPropagator, e Envelope) []kafka.Header {
	h := []kafka.Header{
		{Key: HeaderEventID, Value: []byte(e.EventID)},
		{Key: HeaderEventType, Value: []byte(e.EventType)},
		{Key: HeaderProducer, Value: []byte(e.Producer)},
		{Key: HeaderOccurredAt, Value: []byte(e.OccurredAt.UTC().Format(time.RFC3339Nano))},
	}
	prop.Inject(ctx, (*carrier)(&h))
	return h
}

// Parse reads the envelope from headers and returns ctx extended with the
// producer's trace context, so a consumer span continues the same trace.
func Parse(ctx context.Context, prop propagation.TextMapPropagator, headers []kafka.Header) (context.Context, Envelope, error) {
	c := carrier(headers)
	e := Envelope{
		EventID:   c.Get(HeaderEventID),
		EventType: c.Get(HeaderEventType),
		Producer:  c.Get(HeaderProducer),
	}
	if e.EventID == "" {
		return ctx, e, ErrNoEventID
	}
	if v := c.Get(HeaderOccurredAt); v != "" {
		t, err := time.Parse(time.RFC3339Nano, v)
		if err != nil {
			return ctx, e, err
		}
		e.OccurredAt = t
	}
	return prop.Extract(ctx, &c), e, nil
}

// carrier adapts Kafka headers to propagation.TextMapCarrier.
type carrier []kafka.Header

func (c *carrier) Get(key string) string {
	for _, h := range *c {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}

func (c *carrier) Set(key, value string) {
	*c = append(*c, kafka.Header{Key: key, Value: []byte(value)})
}

func (c *carrier) Keys() []string {
	keys := make([]string, len(*c))
	for i, h := range *c {
		keys[i] = h.Key
	}
	return keys
}
