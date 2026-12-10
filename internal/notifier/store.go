package notifier

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
)

const schema = `
CREATE TABLE IF NOT EXISTS notifications (
	id          uuid PRIMARY KEY DEFAULT uuidv7(),
	event_id    text NOT NULL,
	order_id    text NOT NULL,
	customer_id text NOT NULL,
	created_at  timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS processed_events (
	event_id     text PRIMARY KEY,
	processed_at timestamptz NOT NULL DEFAULT now()
);
`

// Store keeps notifications and the processed-event ledger in Postgres.
type Store struct {
	db *pgxpool.Pool
}

func NewStore(db *pgxpool.Pool) *Store { return &Store{db: db} }

func (s *Store) Migrate(ctx context.Context) error {
	_, err := s.db.Exec(ctx, schema)
	return err
}

// Notify writes the notification. With dedup, the ledger row and the
// notification commit in the same transaction, so a redelivered event is a no-op.
func (s *Store) Notify(ctx context.Context, n Notification, dedup bool) (bool, error) {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback(ctx) }() // no-op after Commit

	if dedup {
		tag, err := tx.Exec(ctx, `INSERT INTO processed_events (event_id) VALUES ($1) ON CONFLICT DO NOTHING`, n.EventID)
		if err != nil {
			return false, err
		}
		if tag.RowsAffected() == 0 {
			return false, nil
		}
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO notifications (event_id, order_id, customer_id) VALUES ($1, $2, $3)`,
		n.EventID, n.OrderID, n.CustomerID); err != nil {
		return false, err
	}
	return true, tx.Commit(ctx)
}
