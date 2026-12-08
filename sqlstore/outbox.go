package sqlstore

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	states "github.com/abdulsalamalkhatib96/laravel-go-model-states"
)

// OutboxSink stores stable event IDs in the transition's transaction. It never
// contacts external services. Schema must have been migrated beforehand.
type OutboxSink struct{ Config Config }

func (o OutboxSink) AppendEvent(ctx context.Context, tx states.Tx, event states.Event) error {
	db, err := SQL(tx)
	if err != nil {
		return err
	}
	c, err := NormalizeConfig(o.Config)
	if err != nil {
		return err
	}
	if current, ok := tx.(interface{ Config() Config }); ok && current.Config() != c {
		return fmt.Errorf("%w: outbox config differs from transaction", states.ErrInvalidBinding)
	}
	if event.ID == "" || len(event.ID) > 191 || !validBindingID(event.Entry.Result.BindingID) {
		return fmt.Errorf("%w: invalid outbox event ID", states.ErrInvalidRequest)
	}
	event.Entry.Result.Status = states.Committed
	raw, err := json.Marshal(event)
	if err != nil {
		return err
	}
	r := event.Entry.Result
	q := "INSERT INTO " + c.quote(c.OutboxTable) + " (event_id, scope_id, new_version, occurred_at, event_json, published_at) VALUES (?, ?, ?, ?, ?, NULL)"
	_, err = db.ExecContext(ctx, c.bind(q), event.ID, scope(r.BindingID, r.SubjectType, r.Subject, r.StateField), r.NewVersion, r.OccurredAt.UnixMicro(), string(raw))
	return err
}

// PendingEvents is for a trusted system outbox worker, not a tenant-facing API.
// Multiple workers may receive the same event. Consumers must deduplicate by ID
// and, when ordering matters, track subject + state field + NewVersion.
func (s *Store) PendingEvents(ctx context.Context, limit int) ([]states.Event, error) {
	if limit < 1 || limit > 1000 {
		return nil, fmt.Errorf("%w: outbox batch limit must be 1..1000", states.ErrInvalidRequest)
	}
	c := s.config
	q := "SELECT event_json FROM " + c.quote(c.OutboxTable) + " WHERE published_at IS NULL ORDER BY occurred_at, event_id LIMIT ?"
	rows, err := s.db.QueryContext(ctx, c.bind(q), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	events := make([]states.Event, 0)
	for rows.Next() {
		var raw string
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		var event states.Event
		if err := json.Unmarshal([]byte(raw), &event); err != nil {
			return nil, err
		}
		events = append(events, event)
	}
	return events, rows.Err()
}

// MarkPublished is called ONLY after the destination acknowledges the event.
// A crash between acknowledgement and this write produces safe redelivery.
func (s *Store) MarkPublished(ctx context.Context, eventID string) error {
	if eventID == "" {
		return fmt.Errorf("%w: missing event ID", states.ErrInvalidRequest)
	}
	c := s.config
	q := "UPDATE " + c.quote(c.OutboxTable) + " SET published_at = ? WHERE event_id = ? AND published_at IS NULL"
	_, err := s.db.ExecContext(ctx, c.bind(q), time.Now().UTC().UnixMicro(), eventID)
	return err
}

// PublishPending attempts one bounded batch and stops on the first failure.
// Publish runs outside database transactions; an error never re-executes a
// transition. Use a context-aware broker client and its event-ID deduplication.
func (s *Store) PublishPending(ctx context.Context, limit int, publish func(context.Context, states.Event) error) (int, error) {
	if publish == nil {
		return 0, fmt.Errorf("%w: missing publisher", states.ErrInvalidRequest)
	}
	events, err := s.PendingEvents(ctx, limit)
	if err != nil {
		return 0, err
	}
	count := 0
	for _, event := range events {
		if err := ctx.Err(); err != nil {
			return count, err
		}
		if err := publish(ctx, event); err != nil {
			return count, err
		}
		if err := s.MarkPublished(ctx, event.ID); err != nil {
			return count, err
		}
		count++
	}
	return count, nil
}

var _ states.TransactionalEventSink = OutboxSink{}
