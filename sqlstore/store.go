package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	states "github.com/abdulsalamalkhatib96/laravel-go-model-states"
	"github.com/abdulsalamalkhatib96/laravel-go-model-states/internal/txcontext"
)

// Store starts independent transactions. PostgreSQL/MySQL use READ COMMITTED
// so a waiting duplicate sees the winner's receipt after acquiring its row lock.
// SQLite serializes writers in the database; configure a busy timeout on every
// connection (for mattn/go-sqlite3 use _busy_timeout=30000).
type Store struct {
	db     *sql.DB
	config Config
}

func New(db *sql.DB, config Config) (*Store, error) {
	if db == nil {
		return nil, fmt.Errorf("%w: nil SQL pool", states.ErrInvalidBinding)
	}
	c, err := NormalizeConfig(config)
	if err != nil {
		return nil, err
	}
	return &Store{db: db, config: c}, nil
}
func (s *Store) Config() Config { return s.config }
func (s *Store) Begin(ctx context.Context) (states.Transaction, error) {
	options := &sql.TxOptions{Isolation: sql.LevelReadCommitted}
	if s.config.Dialect == SQLite {
		options.Isolation = sql.LevelSerializable
	}
	raw, err := s.db.BeginTx(ctx, options)
	if err != nil {
		return nil, err
	}
	life := &lifecycle{}
	session := &Session{ctx: ctx, db: raw, config: s.config, life: life}
	return &Transaction{Session: session, raw: raw}, nil
}

type lifecycle struct {
	closed    bool
	doomed    error
	sequence  uint64
	callbacks []func(context.Context) error
}

// Hooks integrates a framework's savepoint and after-commit implementation.
// Atomic must pass its child transactional context/connection, discard child
// callbacks on rollback, and never invoke AfterCommit on savepoint release.
type Hooks struct {
	Atomic      func(context.Context, func(context.Context, DBTX) error) error
	AfterCommit func(context.Context, func(context.Context) error) error
	Check       func(context.Context) error
}

type Session struct {
	ctx         context.Context
	db          DBTX
	config      Config
	hooks       Hooks
	life        *lifecycle
	scopeClosed bool
}

// Bind is for adapter authors. It never owns Commit/Rollback. The caller must
// provide transaction-scoped DBTX and hooks that fulfill the Tx contract.
func Bind(ctx context.Context, db DBTX, c Config, hooks Hooks) (*Session, error) {
	if ctx == nil || db == nil || hooks.Atomic == nil || hooks.AfterCommit == nil {
		return nil, fmt.Errorf("%w: transactional connection and hooks required", states.ErrUnsupportedCapability)
	}
	normalized, err := NormalizeConfig(c)
	if err != nil {
		return nil, err
	}
	return &Session{ctx: ctx, db: db, config: normalized, hooks: hooks, life: &lifecycle{}}, nil
}
func (s *Session) Context() context.Context { return s.ctx }
func (s *Session) SQL() DBTX                { return s.db }
func (s *Session) Config() Config           { return s.config }
func (s *Session) check() error {
	if s.scopeClosed || s.life.closed {
		return states.ErrTransactionClosed
	}
	if s.life.doomed != nil {
		return &states.Error{Kind: states.ErrTransactionDoomed, Op: "transaction", Cause: s.life.doomed}
	}
	if s.hooks.Check != nil {
		return s.hooks.Check(s.ctx)
	}
	return nil
}

// SQL obtains the same connection used by the transition, for related writes.
func SQL(tx states.Tx) (DBTX, error) {
	s, ok := tx.(interface{ SQL() DBTX })
	if !ok {
		return nil, fmt.Errorf("%w: transaction does not expose SQL", states.ErrUnsupportedCapability)
	}
	if check, ok := tx.(interface{ Check() error }); ok {
		if err := check.Check(); err != nil {
			return nil, err
		}
	}
	return s.SQL(), nil
}
func (s *Session) Check() error { return s.check() }
func (s *Session) AfterCommit(fn func(context.Context) error) error {
	if err := s.check(); err != nil {
		return err
	}
	if fn == nil {
		return fmt.Errorf("%w: nil callback", states.ErrInvalidRequest)
	}
	if s.hooks.AfterCommit != nil {
		return s.hooks.AfterCommit(s.ctx, fn)
	}
	s.life.callbacks = append(s.life.callbacks, fn)
	return nil
}

func (s *Session) Atomic(ctx context.Context, fn func(states.Tx) error) (err error) {
	if err = s.check(); err != nil {
		return err
	}
	if fn == nil {
		return fmt.Errorf("%w: nil transaction callback", states.ErrInvalidRequest)
	}
	if ctx == nil {
		return fmt.Errorf("%w: nil operation context", states.ErrInvalidRequest)
	}
	ctx, cancel := txcontext.Merge(s.ctx, ctx)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.hooks.Atomic != nil {
		return s.hooks.Atomic(ctx, func(childCtx context.Context, db DBTX) error {
			child := &Session{ctx: childCtx, db: db, config: s.config, hooks: s.hooks, life: s.life}
			defer func() { child.scopeClosed = true }()
			if err := fn(child); err != nil {
				return err
			}
			return childCtx.Err()
		})
	}
	s.life.sequence++
	name := fmt.Sprintf("model_states_%d", s.life.sequence)
	if _, err = s.db.ExecContext(ctx, "SAVEPOINT "+name); err != nil {
		return err
	}
	callbackCount := len(s.life.callbacks)
	child := &Session{ctx: ctx, db: s.db, config: s.config, life: s.life}
	rollback := func() error {
		s.life.callbacks = s.life.callbacks[:callbackCount]
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_, rollbackErr := s.db.ExecContext(cleanup, "ROLLBACK TO SAVEPOINT "+name)
		if rollbackErr == nil {
			_, rollbackErr = s.db.ExecContext(cleanup, "RELEASE SAVEPOINT "+name)
		}
		if rollbackErr != nil {
			s.life.doomed = rollbackErr
		}
		return rollbackErr
	}
	defer func() {
		child.scopeClosed = true
		if p := recover(); p != nil {
			_ = rollback()
			panic(p)
		}
	}()
	err = fn(child)
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		if rollbackErr := rollback(); rollbackErr != nil {
			return errors.Join(err, &states.Error{Kind: states.ErrTransactionDoomed, Op: "rollback savepoint", Cause: rollbackErr})
		}
		return err
	}
	if _, err = s.db.ExecContext(ctx, "RELEASE SAVEPOINT "+name); err != nil {
		s.life.callbacks = s.life.callbacks[:callbackCount]
		s.life.doomed = err
		return &states.Error{Kind: states.ErrTransactionDoomed, Op: "release savepoint", Cause: err}
	}
	return nil
}

// Transaction must be committed or rolled back by its owner. Commit never
// retries SQL or callbacks. Callback failure is a PostCommitError.
type Transaction struct {
	*Session
	raw *sql.Tx
}

func (t *Transaction) Commit(ctx context.Context) error {
	if err := t.check(); err != nil {
		if !t.life.closed {
			_ = t.raw.Rollback()
			t.life.closed = true
			t.life.callbacks = nil
		}
		return err
	}
	t.life.closed = true
	if err := ctx.Err(); err != nil {
		t.life.callbacks = nil
		_ = t.raw.Rollback()
		return err
	}
	if err := t.raw.Commit(); err != nil {
		t.life.callbacks = nil
		return &states.Error{Kind: states.ErrOutcomeUnknown, Op: "commit", Cause: err}
	}
	callbacks := t.life.callbacks
	t.life.callbacks = nil
	var failures []error
	for _, fn := range callbacks {
		if err := runCallback(context.WithoutCancel(ctx), fn); err != nil {
			failures = append(failures, err)
		}
	}
	if len(failures) > 0 {
		return &states.PostCommitError{Cause: errors.Join(failures...)}
	}
	return nil
}
func runCallback(ctx context.Context, fn func(context.Context) error) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("callback panic: %v", p)
		}
	}()
	return fn(ctx)
}
func (t *Transaction) Rollback(context.Context) error {
	if t.life.closed {
		return states.ErrTransactionClosed
	}
	t.life.closed = true
	t.life.callbacks = nil
	return t.raw.Rollback()
}

var _ states.Store = (*Store)(nil)
var _ states.Transaction = (*Transaction)(nil)
var _ states.Tx = (*Session)(nil)
