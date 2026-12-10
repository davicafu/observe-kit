package orders

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// EventOrderCreated is the type of the event written for every new order.
const EventOrderCreated = "order.created"

// schema is applied at startup. ClickHouse reads the outbox table through a
// read-only role (PRODUCT_SPEC.md §7.3), so its columns are part of the audit contract.
const schema = `
CREATE TABLE IF NOT EXISTS orders (
	id           uuid PRIMARY KEY DEFAULT uuidv7(),
	customer_id  text NOT NULL,
	amount_cents bigint NOT NULL CHECK (amount_cents > 0),
	created_at   timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS outbox (
	id           uuid PRIMARY KEY DEFAULT uuidv7(),
	aggregate_id uuid NOT NULL,
	event_type   text NOT NULL,
	payload      jsonb NOT NULL,
	traceparent  text NOT NULL DEFAULT '',
	created_at   timestamptz NOT NULL DEFAULT now(),
	published_at timestamptz
);
CREATE INDEX IF NOT EXISTS outbox_pending ON outbox (created_at) WHERE published_at IS NULL;
`

// Store keeps orders and their outbox in Postgres.
type Store struct {
	db *pgxpool.Pool
}

func NewStore(db *pgxpool.Pool) *Store { return &Store{db: db} }

func (s *Store) Migrate(ctx context.Context) error {
	_, err := s.db.Exec(ctx, schema)
	return err
}

// CreateOrder writes the order and its outbox event in one transaction, so an
// event exists if and only if the order does.
func (s *Store) CreateOrder(ctx context.Context, customerID string, amountCents int64, traceparent string) (Event, error) {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return Event{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }() // no-op after Commit

	var orderID string
	var createdAt time.Time
	if err := tx.QueryRow(ctx,
		`INSERT INTO orders (customer_id, amount_cents) VALUES ($1, $2) RETURNING id::text, created_at`,
		customerID, amountCents,
	).Scan(&orderID, &createdAt); err != nil {
		return Event{}, fmt.Errorf("insert order: %w", err)
	}

	payload, err := json.Marshal(map[string]any{
		"order_id": orderID, "customer_id": customerID, "amount_cents": amountCents, "created_at": createdAt,
	})
	if err != nil {
		return Event{}, err
	}
	e := Event{AggregateID: orderID, Type: EventOrderCreated, Payload: payload, Traceparent: traceparent}
	if err := tx.QueryRow(ctx,
		`INSERT INTO outbox (aggregate_id, event_type, payload, traceparent) VALUES ($1, $2, $3, $4) RETURNING id::text, created_at`,
		orderID, e.Type, payload, traceparent,
	).Scan(&e.ID, &e.CreatedAt); err != nil {
		return Event{}, fmt.Errorf("insert outbox: %w", err)
	}
	return e, tx.Commit(ctx)
}

// FetchPending returns unpublished events, oldest first.
// shortcut: no row locking, so it is safe with one relay only; add FOR UPDATE SKIP LOCKED to run replicas.
func (s *Store) FetchPending(ctx context.Context, limit int) ([]Event, error) {
	rows, err := s.db.Query(ctx,
		`SELECT id::text, aggregate_id::text, event_type, payload, traceparent, created_at
		 FROM outbox WHERE published_at IS NULL ORDER BY created_at LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Event, error) {
		var e Event
		err := row.Scan(&e.ID, &e.AggregateID, &e.Type, &e.Payload, &e.Traceparent, &e.CreatedAt)
		return e, err
	})
}

func (s *Store) MarkPublished(ctx context.Context, id string) error {
	_, err := s.db.Exec(ctx, `UPDATE outbox SET published_at = now() WHERE id = $1`, id)
	return err
}
