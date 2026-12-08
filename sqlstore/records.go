package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"

	states "github.com/abdulsalamalkhatib96/laravel-go-model-states"
)

func (s *Session) Load(ctx context.Context, b states.Binding, subject states.Subject, lock bool) (states.Record, error) {
	if err := s.check(); err != nil {
		return states.Record{}, err
	}
	if err := validateAccess(b, subject); err != nil {
		return states.Record{}, err
	}
	c := s.config
	where, args := c.where(b, subject)
	if lock && c.Dialect == SQLite && !c.SQLiteImmediate {
		// SQLite has database-wide write locks. Acquire before the first read so two
		// deferred transactions cannot deadlock while upgrading their shared locks.
		q := "UPDATE " + c.quote(b.Table) + " SET " + c.quote(b.VersionColumn) + " = " + c.quote(b.VersionColumn) + " WHERE " + where
		if _, err := s.db.ExecContext(ctx, q, args...); err != nil {
			return states.Record{}, err
		}
	}
	columns := []string{c.quote(b.StateColumn), c.quote(b.VersionColumn)}
	for _, name := range b.DataColumns {
		columns = append(columns, c.quote(name))
	}
	q := "SELECT " + strings.Join(columns, ", ") + " FROM " + c.quote(b.Table) + " WHERE " + where
	if lock && c.Dialect != SQLite {
		q += " FOR UPDATE"
	}
	var state sql.NullString
	var version int64
	values := make([]any, len(b.DataColumns))
	dest := []any{&state, &version}
	for i := range values {
		dest = append(dest, &values[i])
	}
	if err := s.db.QueryRowContext(ctx, c.bind(q), args...).Scan(dest...); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return states.Record{}, states.ErrNotFound
		}
		return states.Record{}, err
	}
	if !state.Valid {
		return states.Record{}, fmt.Errorf("%w: stored state is NULL", states.ErrUnknownState)
	}
	if version < 0 {
		return states.Record{}, fmt.Errorf("%w: stored version is negative", states.ErrInvalidRequest)
	}
	record := states.Record{State: state.String, Version: version, Data: make(map[string]any, len(values))}
	for i, v := range values {
		if data, ok := v.([]byte); ok {
			v = append([]byte(nil), data...)
		}
		record.Data[b.DataColumns[i]] = v
	}
	return record, nil
}

func (s *Session) CompareAndSwap(ctx context.Context, b states.Binding, subject states.Subject, previous states.Record, next string, patch states.Changes) error {
	if err := s.check(); err != nil {
		return err
	}
	if err := validateAccess(b, subject); err != nil {
		return err
	}
	if err := validateChanges(b, patch); err != nil {
		return err
	}
	if previous.Version < 0 || previous.Version == math.MaxInt64 || next == "" {
		return fmt.Errorf("%w: invalid version or target state", states.ErrInvalidRequest)
	}
	c := s.config
	sets := []string{c.quote(b.StateColumn) + " = ?", c.quote(b.VersionColumn) + " = " + c.quote(b.VersionColumn) + " + 1"}
	args := []any{next}
	keys := make([]string, 0, len(patch))
	for k := range patch {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		sets = append(sets, c.quote(k)+" = ?")
		args = append(args, patch[k])
	}
	where, scoped := c.where(b, subject)
	args = append(args, scoped...)
	where += " AND " + c.quote(b.StateColumn) + " = ? AND " + c.quote(b.VersionColumn) + " = ?"
	args = append(args, previous.State, previous.Version)
	q := "UPDATE " + c.quote(b.Table) + " SET " + strings.Join(sets, ", ") + " WHERE " + where
	result, err := s.db.ExecContext(ctx, c.bind(q), args...)
	if err != nil {
		return err
	}
	count, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if count == 0 {
		return states.ErrVersionConflict
	}
	if count != 1 {
		return fmt.Errorf("%w: CAS updated %d rows; model identity must be unique", states.ErrInvalidBinding, count)
	}
	return nil
}

func (s *Session) existsSQL(b states.Binding, subject states.Subject) (string, []any) {
	where, args := s.config.where(b, subject)
	return "EXISTS (SELECT 1 FROM " + s.config.quote(b.Table) + " WHERE " + where + ")", args
}
