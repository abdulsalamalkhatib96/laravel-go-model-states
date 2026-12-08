// Package laravel integrates model states with Laravel Go's native transaction,
// event, validation, query and package registration APIs.
package laravel

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	states "github.com/abdulsalamalkhatib96/laravel-go-model-states"
	"github.com/abdulsalamalkhatib96/laravel-go-model-states/sqlstore"
	"go.laravel.com/db"
)

// Store uses the database selected by the trusted Laravel context, including
// named connections. Its settings are copied at construction. An empty Dialect
// is inferred from that connection; a supplied dialect must match it.
type Store struct{ config sqlstore.Config }

func NewStore(config sqlstore.Config) *Store { return &Store{config: config} }

// Begin owns the outer transaction. Existing transactions must use Join and
// states.ExecuteInTransaction so releasing a savepoint cannot mean committed.
func (s *Store) Begin(ctx context.Context) (states.Transaction, error) {
	conn, err := connection(ctx)
	if err != nil {
		return nil, err
	}
	if conn.InTransaction() {
		return nil, fmt.Errorf("laravel states: Begin inside a transaction; use Join and ExecuteInTransaction: %w", states.ErrUnsupportedCapability)
	}
	config, err := s.configFor(conn)
	if err != nil {
		return nil, err
	}
	native, err := conn.Writer().Begin(ctx)
	if err != nil {
		return nil, err
	}
	tx := &transaction{native: native, life: &nativeLifecycle{}}
	tx.Session, err = bind(native.Context(ctx), native, config, tx.life)
	if err != nil {
		_ = native.Rollback(ctx)
		return nil, err
	}
	return tx, nil
}

// Join binds an existing Laravel transaction without taking ownership of its
// commit. ExecuteInTransaction creates a native savepoint before writing.
func (s *Store) Join(ctx context.Context) (states.Tx, error) {
	conn, err := connection(ctx)
	if err != nil {
		return nil, err
	}
	if !conn.InTransaction() {
		return nil, fmt.Errorf("laravel states: Join requires an active transaction: %w", states.ErrUnsupportedCapability)
	}
	config, err := s.configFor(conn)
	if err != nil {
		return nil, err
	}
	if err := usable(ctx, conn); err != nil {
		return nil, err
	}
	return bind(ctx, conn, config, &nativeLifecycle{})
}

func (s *Store) configFor(conn *db.DB) (sqlstore.Config, error) {
	cfg := s.config
	dialect, err := dialectOf(conn.Dialect())
	if err != nil {
		return cfg, err
	}
	if cfg.Dialect != "" && cfg.Dialect != dialect {
		return cfg, fmt.Errorf("laravel states: configured dialect does not match context database: %w", states.ErrUnsupportedCapability)
	}
	cfg.Dialect = dialect
	// Laravel's pinned SQLite driver starts immediate write transactions.
	if dialect == sqlstore.SQLite {
		cfg.SQLiteImmediate = true
	}
	return sqlstore.NormalizeConfig(cfg)
}

func dialectOf(dialect db.Dialect) (sqlstore.Dialect, error) {
	switch dialect {
	case db.SQLite:
		return sqlstore.SQLite, nil
	case db.Postgres:
		return sqlstore.Postgres, nil
	case db.MySQL:
		return sqlstore.MySQL, nil
	default:
		return "", fmt.Errorf("laravel states: database dialect %s: %w", dialect, states.ErrUnsupportedCapability)
	}
}

func connection(ctx context.Context) (conn *db.DB, err error) {
	defer func() {
		if recover() != nil {
			conn = nil
			err = fmt.Errorf("laravel states: context has no database: %w", states.ErrUnsupportedCapability)
		}
	}()
	return db.From(ctx), nil
}

type nativeLifecycle struct {
	closed atomic.Bool
	doomed error
}

func (l *nativeLifecycle) check() error {
	if l.doomed != nil {
		return errors.Join(states.ErrTransactionDoomed, l.doomed)
	}
	if l.closed.Load() {
		return states.ErrTransactionClosed
	}
	return nil
}

// Laravel v0.2.0 intentionally permits AfterCommit on an already committed or
// released frame. A read-only probe uses its actual transaction usability
// checks, so a captured states.Tx cannot register work after its scope ended.
func usable(ctx context.Context, conn *db.DB) error {
	_, err := conn.ExecContext(ctx, "SELECT 1")
	if errors.Is(err, db.ErrTransactionEnded) {
		return errors.Join(states.ErrTransactionClosed, err)
	}
	return err
}

func bind(ctx context.Context, conn *db.DB, cfg sqlstore.Config, life *nativeLifecycle) (*sqlstore.Session, error) {
	return sqlstore.Bind(ctx, conn, cfg, sqlstore.Hooks{
		Check: func(context.Context) error { return life.check() },
		Atomic: func(parent context.Context, fn func(context.Context, sqlstore.DBTX) error) (err error) {
			native := db.From(parent)
			if !native.InTransaction() {
				return fmt.Errorf("laravel states: savepoint requires transaction: %w", states.ErrUnsupportedCapability)
			}
			child, err := native.Begin(parent)
			if err != nil {
				return err
			}
			finished := false
			doom := func(cause error) error {
				life.doomed = cause
				life.closed.Store(true)
				cleanup, cancel := context.WithTimeout(context.WithoutCancel(parent), 5*time.Second)
				defer cancel()
				return errors.Join(states.ErrTransactionDoomed, cause, native.Rollback(cleanup))
			}
			defer func() {
				if !finished {
					cleanup, cancel := context.WithTimeout(context.WithoutCancel(parent), 5*time.Second)
					defer cancel()
					if cleanupErr := child.Rollback(cleanup); cleanupErr != nil {
						err = errors.Join(err, doom(cleanupErr))
					}
				}
			}()
			childCtx := child.Context(parent)
			if err = fn(childCtx, child); err != nil {
				return err
			}
			if err = child.Commit(childCtx); err != nil {
				return doom(err)
			}
			finished = true
			return nil
		},
		AfterCommit: func(txCtx context.Context, fn func(context.Context) error) error {
			if err := usable(txCtx, db.From(txCtx)); err != nil {
				return err
			}
			var deferred atomic.Bool
			err := db.AfterCommit(txCtx, func(committedCtx context.Context) error {
				if !deferred.Load() {
					return states.ErrTransactionClosed
				}
				life.closed.Store(true)
				// Atomic's temporary operation context is canceled when its
				// savepoint finishes. Post-commit work must not inherit that
				// internal cancellation after the outer transaction commits.
				return fn(context.WithoutCancel(committedCtx))
			})
			deferred.Store(true)
			return err
		},
	})
}

type transaction struct {
	*sqlstore.Session
	native *db.DB
	ended  bool
	life   *nativeLifecycle
}

func (t *transaction) Commit(ctx context.Context) error {
	if t.ended {
		return states.ErrTransactionClosed
	}
	if err := t.life.check(); err != nil {
		_ = t.Rollback(context.WithoutCancel(ctx))
		return err
	}
	if err := ctx.Err(); err != nil {
		return errors.Join(err, t.Rollback(context.WithoutCancel(ctx)))
	}
	t.ended = true
	t.life.closed.Store(true)
	err := t.native.Commit(ctx)
	if err == nil {
		return nil
	}
	var callback *db.AfterCommitError
	if errors.As(err, &callback) {
		return &states.PostCommitError{Cause: err}
	}
	// If cancellation prevented COMMIT from being sent, close the still-open
	// transaction too. Rollback cannot reverse an already successful commit.
	_ = t.native.Rollback(context.WithoutCancel(ctx))
	// A failed network response to COMMIT does not prove a rollback.
	return fmt.Errorf("laravel states: commit failed: %w", errors.Join(states.ErrOutcomeUnknown, err))
}

func (t *transaction) Rollback(ctx context.Context) error {
	if t.ended {
		return nil
	}
	t.ended = true
	t.life.closed.Store(true)
	return t.native.Rollback(ctx)
}

var _ states.Store = (*Store)(nil)
var _ states.Transaction = (*transaction)(nil)
