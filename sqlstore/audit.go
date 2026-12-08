package sqlstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	states "github.com/abdulsalamalkhatib96/laravel-go-model-states"
)

func (s *Session) FindReceipt(ctx context.Context, b states.Binding, subject states.Subject, key string) (states.Receipt, bool, error) {
	if err := s.check(); err != nil {
		return states.Receipt{}, false, err
	}
	if err := validateAccess(b, subject); err != nil {
		return states.Receipt{}, false, err
	}
	if key == "" || len(key) > 256 {
		return states.Receipt{}, false, fmt.Errorf("%w: idempotency key must be 1..256 bytes", states.ErrInvalidRequest)
	}
	args := []any{scopeFor(b, subject), keyHash(key)}
	q := "SELECT receipt_json FROM " + s.config.quote(s.config.ReceiptsTable) + " WHERE scope_id = ? AND key_hash = ?"
	if s.config.Dialect == SQLite {
		exists, scoped := s.existsSQL(b, subject)
		q += " AND " + exists
		args = append(args, scoped...)
	} else {
		// A native MySQL outer transaction may already have a REPEATABLE READ
		// snapshot. Both reads must be current locking reads: waiting on the
		// model lock and then doing a consistent receipt read could miss the
		// winning transaction's receipt. Lock the model first everywhere to
		// preserve the runtime's model -> receipt lock order.
		if _, err := s.Load(ctx, b, subject, true); err != nil {
			if errors.Is(err, states.ErrNotFound) {
				return states.Receipt{}, false, nil
			}
			return states.Receipt{}, false, err
		}
		q += " FOR UPDATE"
	}
	var raw string
	if err := s.db.QueryRowContext(ctx, s.config.bind(q), args...).Scan(&raw); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return states.Receipt{}, false, nil
		}
		return states.Receipt{}, false, err
	}
	var receipt states.Receipt
	if err := json.Unmarshal([]byte(raw), &receipt); err != nil {
		return states.Receipt{}, false, fmt.Errorf("sqlstore: corrupt receipt: %w", err)
	}
	if receipt.Key != key || receipt.Result.Subject != subject || receipt.Result.SubjectType != b.SubjectType || receipt.Result.StateField != b.StateColumn || receipt.Result.BindingID != b.Identity() {
		return states.Receipt{}, false, fmt.Errorf("%w: receipt scope mismatch", states.ErrIdempotencyConflict)
	}
	receipt.Result.Status = states.Committed
	return receipt, true, nil
}

func (s *Session) SaveReceipt(ctx context.Context, b states.Binding, subject states.Subject, receipt states.Receipt) error {
	if err := s.check(); err != nil {
		return err
	}
	if err := validateAccess(b, subject); err != nil {
		return err
	}
	if receipt.Key == "" || len(receipt.Key) > 256 || receipt.Fingerprint == "" || receipt.Result.Subject != subject || receipt.Result.SubjectType != b.SubjectType || receipt.Result.StateField != b.StateColumn || receipt.Result.BindingID != b.Identity() {
		return fmt.Errorf("%w: invalid receipt", states.ErrInvalidRequest)
	}
	receipt.Result.Status = states.Committed
	receipt.Result.Replayed = false
	raw, err := json.Marshal(receipt)
	if err != nil {
		return err
	}
	exists, args := s.existsSQL(b, subject)
	args = append([]any{scopeFor(b, subject), keyHash(receipt.Key), receipt.Result.OccurredAt.UnixMicro(), string(raw)}, args...)
	q := "INSERT INTO " + s.config.quote(s.config.ReceiptsTable) + " (scope_id, key_hash, created_at, receipt_json) SELECT ?, ?, ?, ? WHERE " + exists
	res, err := s.db.ExecContext(ctx, s.config.bind(q), args...)
	if err != nil {
		return err
	}
	count, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if count != 1 {
		return states.ErrNotFound
	}
	return nil
}

func (s *Session) AppendHistory(ctx context.Context, entry states.HistoryEntry) error {
	if err := s.check(); err != nil {
		return err
	}
	result := entry.Result
	if result.TransitionID == "" || len(result.TransitionID) > 128 || result.Subject.ID == "" || result.SubjectType == "" || !validIdentifier(result.StateField) || !validBindingID(result.BindingID) || result.NewVersion <= result.PreviousVersion {
		return fmt.Errorf("%w: invalid history entry", states.ErrInvalidRequest)
	}
	entry.Result.Status = states.Committed
	entry.Result.Replayed = false
	raw, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	q := "INSERT INTO " + s.config.quote(s.config.HistoryTable) + " (transition_id, scope_id, new_version, occurred_at, entry_json) VALUES (?, ?, ?, ?, ?)"
	_, err = s.db.ExecContext(ctx, s.config.bind(q), result.TransitionID, scope(result.BindingID, result.SubjectType, result.Subject, result.StateField), result.NewVersion, result.OccurredAt.UnixMicro(), string(raw))
	return err
}

func (s *Session) History(ctx context.Context, b states.Binding, subject states.Subject, query states.HistoryQuery) ([]states.HistoryEntry, error) {
	if err := s.check(); err != nil {
		return nil, err
	}
	if err := validateAccess(b, subject); err != nil {
		return nil, err
	}
	if query.Limit == 0 {
		query.Limit = 50
	}
	if query.Limit < 1 || query.Limit > 100 || query.BeforeVersion < 0 {
		return nil, fmt.Errorf("%w: history page limit must be 1..100", states.ErrInvalidRequest)
	}
	q := "SELECT entry_json FROM " + s.config.quote(s.config.HistoryTable) + " WHERE scope_id = ?"
	args := []any{scopeFor(b, subject)}
	if query.BeforeVersion > 0 {
		q += " AND new_version < ?"
		args = append(args, query.BeforeVersion)
	}
	exists, scoped := s.existsSQL(b, subject)
	q += " AND " + exists
	args = append(args, scoped...)
	q += " ORDER BY new_version DESC LIMIT ?"
	args = append(args, query.Limit)
	rows, err := s.db.QueryContext(ctx, s.config.bind(q), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	entries := make([]states.HistoryEntry, 0)
	for rows.Next() {
		var raw string
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		var e states.HistoryEntry
		if err := json.Unmarshal([]byte(raw), &e); err != nil {
			return nil, fmt.Errorf("sqlstore: corrupt history: %w", err)
		}
		if e.Result.Subject != subject || e.Result.SubjectType != b.SubjectType || e.Result.StateField != b.StateColumn || e.Result.BindingID != b.Identity() {
			return nil, fmt.Errorf("sqlstore: corrupt history scope")
		}
		e.Result.Status = states.Committed
		entries = append(entries, e)
	}
	return entries, rows.Err()
}
