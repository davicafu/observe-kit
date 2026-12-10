package orders

import (
	"encoding/json"
	"log/slog"
	"net/http"

	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/davicafu/observe-kit/internal/checkpoint"
)

type createOrderRequest struct {
	CustomerID  string `json:"customer_id"`
	AmountCents int64  `json:"amount_cents"`
}

// CreateOrderHandler serves POST /orders.
func CreateOrderHandler(store *Store, cp *checkpoint.Emitter, prop propagation.TextMapPropagator, tracer trace.Tracer, topic string, log *slog.Logger) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := prop.Extract(r.Context(), propagation.HeaderCarrier(r.Header))
		ctx, span := tracer.Start(ctx, "POST /orders", trace.WithSpanKind(trace.SpanKindServer))
		defer span.End()

		var req createOrderRequest
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&req); err != nil ||
			req.CustomerID == "" || req.AmountCents <= 0 {
			http.Error(w, `body must be {"customer_id": non-empty string, "amount_cents": positive integer}`, http.StatusBadRequest)
			return
		}

		// The outbox row stores this request's trace context so the relay can continue it.
		tc := propagation.MapCarrier{}
		prop.Inject(ctx, tc)

		e, err := store.CreateOrder(ctx, req.CustomerID, req.AmountCents, tc["traceparent"])
		if err != nil {
			span.RecordError(err)
			log.ErrorContext(ctx, "create order failed", "error", err)
			http.Error(w, "could not create order", http.StatusInternalServerError)
			return
		}
		cp.Emit(ctx, checkpoint.Committed, checkpoint.Point{EventID: e.ID, EventType: e.Type, Topic: topic})
		log.InfoContext(ctx, "order created", "order_id", e.AggregateID, "event_id", e.ID)

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]string{"order_id": e.AggregateID, "event_id": e.ID})
	})
}
