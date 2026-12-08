package integration

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	states "github.com/abdulsalamalkhatib96/laravel-go-model-states"
	"github.com/abdulsalamalkhatib96/laravel-go-model-states/sqlstore"
	_ "github.com/go-sql-driver/mysql"
	_ "github.com/jackc/pgx/v5/stdlib"
	_ "github.com/mattn/go-sqlite3"
)

type database struct {
	name    string
	dialect sqlstore.Dialect
	driver  string
	dsn     string
}

func databases(t *testing.T) []database {
	t.Helper()
	return []database{
		{"sqlite", sqlstore.SQLite, "sqlite3", "file:" + filepath.Join(t.TempDir(), "states.db") + "?_busy_timeout=30000&_journal_mode=WAL"},
		{"postgres", sqlstore.Postgres, "pgx", os.Getenv("MODEL_STATES_POSTGRES_DSN")},
		{"mysql", sqlstore.MySQL, "mysql", os.Getenv("MODEL_STATES_MYSQL_DSN")},
	}
}

type fixture struct {
	db      *sql.DB
	store   *sqlstore.Store
	binding states.Binding
	config  sqlstore.Config
	dialect sqlstore.Dialect
}

func setup(t *testing.T, d database) *fixture {
	t.Helper()
	ctx := context.Background()
	db, err := sql.Open(d.driver, d.dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	db.SetMaxOpenConns(24)
	db.SetMaxIdleConns(24)
	if err = db.PingContext(ctx); err != nil {
		t.Fatal(err)
	}
	suffix := fmt.Sprintf("%x", time.Now().UnixNano())
	c := sqlstore.Config{Dialect: d.dialect, HistoryTable: "mst_history_" + suffix, ReceiptsTable: "mst_receipts_" + suffix, OutboxTable: "mst_outbox_" + suffix}
	b := states.Binding{SubjectType: "order", Table: "mst_orders_" + suffix, IDColumn: "id", TenantColumn: "tenant_id", StateColumn: "state", VersionColumn: "version", DeletedAtColumn: "deleted_at", DataColumns: []string{"reason", "other_state"}}
	store, err := sqlstore.New(db, c)
	if err != nil {
		t.Fatal(err)
	}
	f := &fixture{db: db, store: store, binding: b, config: c, dialect: d.dialect}
	q := fmt.Sprintf("CREATE TABLE %s (id VARCHAR(128) NOT NULL, tenant_id VARCHAR(128) NOT NULL, state VARCHAR(64) NULL, other_state VARCHAR(64) NOT NULL, version BIGINT NOT NULL, reason TEXT NULL, deleted_at BIGINT NULL, PRIMARY KEY (tenant_id,id))", f.quote(b.Table))
	if d.dialect == sqlstore.MySQL {
		q += " ENGINE=InnoDB"
	}
	if _, err = db.ExecContext(ctx, q); err != nil {
		t.Fatal(err)
	}
	if err = store.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err = store.Migrate(ctx); err != nil {
		t.Fatalf("repeat migration: %v", err)
	}
	t.Cleanup(func() {
		for _, table := range []string{c.HistoryTable, c.ReceiptsTable, c.OutboxTable, b.Table} {
			_, _ = db.ExecContext(context.Background(), "DROP TABLE IF EXISTS "+f.quote(table))
		}
	})
	return f
}
func (f *fixture) quote(id string) string {
	if f.dialect == sqlstore.MySQL {
		return "`" + id + "`"
	}
	return `"` + id + `"`
}
func (f *fixture) bind(q string) string {
	if f.dialect != sqlstore.Postgres {
		return q
	}
	var b strings.Builder
	n := 0
	for _, r := range q {
		if r == '?' {
			n++
			fmt.Fprintf(&b, "$%d", n)
		} else {
			b.WriteRune(r)
		}
	}
	return b.String()
}
func (f *fixture) seed(t *testing.T, subject states.Subject, state any) {
	t.Helper()
	q := "INSERT INTO " + f.quote(f.binding.Table) + " (id,tenant_id,state,other_state,version) VALUES (?,?,?,'waiting',0)"
	if _, err := f.db.Exec(f.bind(q), subject.ID, subject.TenantID, state); err != nil {
		t.Fatal(err)
	}
}
func (f *fixture) read(t *testing.T, subject states.Subject) states.Record {
	t.Helper()
	tx, err := f.store.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.Background())
	r, err := tx.Load(context.Background(), f.binding, subject, false)
	if err != nil {
		t.Fatal(err)
	}
	return r
}
func (f *fixture) entry(subject states.Subject, id string, previous states.Record) states.HistoryEntry {
	return states.HistoryEntry{Result: states.Result{TransitionID: id, BindingID: f.binding.Identity(), Machine: "order.state", DefinitionRevision: 1, SubjectType: f.binding.SubjectType, Subject: subject, StateField: f.binding.StateColumn, Action: "approve", From: previous.State, To: "approved", PreviousVersion: previous.Version, NewVersion: previous.Version + 1, OccurredAt: time.Now().UTC(), Status: states.Pending}, Actor: states.Actor{Type: "user", ID: "admin"}, Reason: "approved", Metadata: map[string]string{"source": "test"}}
}
func (f *fixture) transition(ctx context.Context, subject states.Subject, key string, expected int64, calls, events *atomic.Int64) (bool, error) {
	tx, err := f.store.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)
	before, err := tx.Load(ctx, f.binding, subject, true)
	if err != nil {
		return false, err
	}
	if key != "" {
		old, ok, err := tx.FindReceipt(ctx, f.binding, subject, key)
		if err != nil {
			return false, err
		}
		if ok {
			if old.Fingerprint != "same" {
				return false, states.ErrIdempotencyConflict
			}
			if err := tx.Commit(ctx); err != nil {
				return false, err
			}
			return true, nil
		}
	}
	if before.Version != expected {
		return false, states.ErrVersionConflict
	}
	calls.Add(1)
	if err := tx.CompareAndSwap(ctx, f.binding, subject, before, "approved", states.Changes{"reason": "reviewed"}); err != nil {
		return false, err
	}
	entry := f.entry(subject, fmt.Sprintf("tr-%d", time.Now().UnixNano()), before)
	if err := tx.AppendHistory(ctx, entry); err != nil {
		return false, err
	}
	if key != "" {
		if err := tx.SaveReceipt(ctx, f.binding, subject, states.Receipt{Key: key, Fingerprint: "same", Result: entry.Result}); err != nil {
			return false, err
		}
	}
	if err := (sqlstore.OutboxSink{Config: f.config}).AppendEvent(ctx, tx, states.Event{ID: entry.Result.TransitionID + "-committed", Type: states.TransitionCommitted, Entry: entry}); err != nil {
		return false, err
	}
	if err := tx.AfterCommit(func(context.Context) error { events.Add(1); return nil }); err != nil {
		return false, err
	}
	return false, tx.Commit(ctx)
}

func TestSQLContract(t *testing.T) {
	for _, d := range databases(t) {
		t.Run(d.name, func(t *testing.T) {
			if d.dsn == "" {
				if os.Getenv("MODEL_STATES_REQUIRE_DATABASES") == "1" {
					t.Fatal("required database DSN is missing: " + d.name)
				}
				t.Skip("set MODEL_STATES_" + strings.ToUpper(d.name) + "_DSN to run actual database contract")
			}
			t.Run("ConcurrencyDifferentKeys", func(t *testing.T) {
				f := setup(t, d)
				s := states.Subject{ID: "one", TenantID: "tenant-a"}
				f.seed(t, s, "pending")
				var calls, events, success, conflicts atomic.Int64
				var wg sync.WaitGroup
				errs := make(chan error, 100)
				for i := 0; i < 100; i++ {
					wg.Add(1)
					go func(i int) {
						defer wg.Done()
						_, err := f.transition(context.Background(), s, fmt.Sprintf("key-%d", i), 0, &calls, &events)
						if err == nil {
							success.Add(1)
						} else if errors.Is(err, states.ErrVersionConflict) {
							conflicts.Add(1)
						} else {
							errs <- err
						}
					}(i)
				}
				wg.Wait()
				close(errs)
				for err := range errs {
					t.Error(err)
				}
				if success.Load() != 1 || conflicts.Load() != 99 || calls.Load() != 1 || events.Load() != 1 {
					t.Fatalf("success=%d conflict=%d handler=%d events=%d", success.Load(), conflicts.Load(), calls.Load(), events.Load())
				}
				if got := f.read(t, s); got.Version != 1 || got.State != "approved" {
					t.Fatalf("record=%+v", got)
				}
			})
			t.Run("ConcurrencySameKey", func(t *testing.T) {
				f := setup(t, d)
				s := states.Subject{ID: "one", TenantID: "tenant-a"}
				f.seed(t, s, "pending")
				var calls, events, replays atomic.Int64
				var wg sync.WaitGroup
				errs := make(chan error, 100)
				for i := 0; i < 100; i++ {
					wg.Add(1)
					go func() {
						defer wg.Done()
						replay, err := f.transition(context.Background(), s, "same-key", 0, &calls, &events)
						if err != nil {
							errs <- err
						}
						if replay {
							replays.Add(1)
						}
					}()
				}
				wg.Wait()
				close(errs)
				for err := range errs {
					t.Error(err)
				}
				if calls.Load() != 1 || events.Load() != 1 || replays.Load() != 99 {
					t.Fatalf("handler=%d events=%d replay=%d", calls.Load(), events.Load(), replays.Load())
				}
				tx, err := f.store.Begin(context.Background())
				if err != nil {
					t.Fatal(err)
				}
				defer tx.Rollback(context.Background())
				h, err := tx.History(context.Background(), f.binding, s, states.HistoryQuery{Limit: 100})
				if err != nil {
					t.Fatal(err)
				}
				if len(h) != 1 {
					t.Fatalf("history=%d", len(h))
				}
				pending, err := f.store.PendingEvents(context.Background(), 10)
				if err != nil || len(pending) != 1 {
					t.Fatalf("outbox=%v %v", pending, err)
				}
			})
			t.Run("SavepointRollbackAndOuterRollback", func(t *testing.T) {
				f := setup(t, d)
				s := states.Subject{ID: "one", TenantID: "tenant-a"}
				f.seed(t, s, "pending")
				ctx := context.Background()
				tx, err := f.store.Begin(ctx)
				if err != nil {
					t.Fatal(err)
				}
				defer tx.Rollback(ctx)
				var events atomic.Int64
				failure := errors.New("handler failed")
				err = tx.Atomic(ctx, func(child states.Tx) error {
					before, e := child.Load(ctx, f.binding, s, true)
					if e != nil {
						return e
					}
					if e = child.CompareAndSwap(ctx, f.binding, s, before, "approved", nil); e != nil {
						return e
					}
					entry := f.entry(s, "rolled-back", before)
					if e = child.AppendHistory(ctx, entry); e != nil {
						return e
					}
					if e = child.SaveReceipt(ctx, f.binding, s, states.Receipt{Key: "failed-key", Fingerprint: "same", Result: entry.Result}); e != nil {
						return e
					}
					if e = (sqlstore.OutboxSink{Config: f.config}).AppendEvent(ctx, child, states.Event{ID: "rollback-event", Type: states.TransitionCommitted, Entry: entry}); e != nil {
						return e
					}
					if e = child.AfterCommit(func(context.Context) error { events.Add(1); return nil }); e != nil {
						return e
					}
					return failure
				})
				if !errors.Is(err, failure) {
					t.Fatalf("got %v", err)
				}
				after, err := tx.Load(ctx, f.binding, s, false)
				if err != nil {
					t.Fatal(err)
				}
				if after.State != "pending" || after.Version != 0 {
					t.Fatalf("savepoint did not roll back: %+v", after)
				}
				if _, ok, err := tx.FindReceipt(ctx, f.binding, s, "failed-key"); err != nil || ok {
					t.Fatalf("receipt survived: %v %v", ok, err)
				}
				h, err := tx.History(ctx, f.binding, s, states.HistoryQuery{})
				if err != nil || len(h) != 0 {
					t.Fatalf("history survived: %v %v", h, err)
				}
				if err = tx.Commit(ctx); err != nil {
					t.Fatal(err)
				}
				if events.Load() != 0 {
					t.Fatal("callback survived savepoint rollback")
				}
				pending, err := f.store.PendingEvents(ctx, 10)
				if err != nil || len(pending) != 0 {
					t.Fatalf("outbox survived: %v %v", pending, err)
				}
				tx, err = f.store.Begin(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if err = tx.Atomic(ctx, func(child states.Tx) error {
					before, e := child.Load(ctx, f.binding, s, true)
					if e != nil {
						return e
					}
					if e = child.CompareAndSwap(ctx, f.binding, s, before, "approved", nil); e != nil {
						return e
					}
					return child.AfterCommit(func(context.Context) error { events.Add(1); return nil })
				}); err != nil {
					t.Fatal(err)
				}
				if events.Load() != 0 {
					t.Fatal("savepoint release emitted event")
				}
				if err = tx.Rollback(ctx); err != nil {
					t.Fatal(err)
				}
				if events.Load() != 0 {
					t.Fatal("rollback emitted event")
				}
				if got := f.read(t, s); got.Version != 0 {
					t.Fatalf("outer rollback=%+v", got)
				}
			})
			t.Run("TenantSoftDeleteUnknownABAAndSharedVersion", func(t *testing.T) {
				f := setup(t, d)
				ctx := context.Background()
				a := states.Subject{ID: "one", TenantID: "tenant-a"}
				b := states.Subject{ID: "one", TenantID: "tenant-b"}
				f.seed(t, a, "pending")
				f.seed(t, b, "pending")
				var calls, events atomic.Int64
				if _, err := f.transition(ctx, a, "key", 0, &calls, &events); err != nil {
					t.Fatal(err)
				}
				tx, err := f.store.Begin(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if _, ok, err := tx.FindReceipt(ctx, f.binding, b, "key"); err != nil || ok {
					t.Fatalf("cross tenant receipt: %v %v", ok, err)
				}
				if h, err := tx.History(ctx, f.binding, b, states.HistoryQuery{}); err != nil || len(h) != 0 {
					t.Fatalf("cross tenant history: %v %v", h, err)
				}
				before, err := tx.Load(ctx, f.binding, a, true)
				if err != nil {
					t.Fatal(err)
				}
				if err = tx.CompareAndSwap(ctx, f.binding, a, before, "pending", nil); err != nil {
					t.Fatal(err)
				}
				if err = tx.Commit(ctx); err != nil {
					t.Fatal(err)
				}
				tx, err = f.store.Begin(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if err = tx.CompareAndSwap(ctx, f.binding, a, states.Record{State: "pending", Version: 0}, "approved", nil); !errors.Is(err, states.ErrVersionConflict) {
					t.Fatalf("ABA allowed: %v", err)
				}
				_ = tx.Rollback(ctx)
				other := f.binding
				other.StateColumn = "other_state"
				other.DataColumns = []string{"reason"}
				tx, err = f.store.Begin(ctx)
				if err != nil {
					t.Fatal(err)
				}
				r, err := tx.Load(ctx, other, a, true)
				if err != nil {
					t.Fatal(err)
				}
				if r.Version != 2 {
					t.Fatalf("version not shared: %d", r.Version)
				}
				if err = tx.CompareAndSwap(ctx, other, a, r, "done", nil); err != nil {
					t.Fatal(err)
				}
				if err = tx.Commit(ctx); err != nil {
					t.Fatal(err)
				}
				if got := f.read(t, a); got.Version != 3 || got.State != "pending" {
					t.Fatalf("multi field %+v", got)
				}
				if _, err = f.db.ExecContext(ctx, f.bind("UPDATE "+f.quote(f.binding.Table)+" SET deleted_at = 1 WHERE tenant_id = ? AND id = ?"), a.TenantID, a.ID); err != nil {
					t.Fatal(err)
				}
				tx, err = f.store.Begin(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if _, err = tx.Load(ctx, f.binding, a, false); !errors.Is(err, states.ErrNotFound) {
					t.Fatalf("deleted visible: %v", err)
				}
				if _, ok, err := tx.FindReceipt(ctx, f.binding, a, "key"); err != nil || ok {
					t.Fatalf("deleted receipt: %v %v", ok, err)
				}
				if h, err := tx.History(ctx, f.binding, a, states.HistoryQuery{}); err != nil || len(h) != 0 {
					t.Fatalf("deleted history: %v %v", h, err)
				}
				_ = tx.Rollback(ctx)
				null := states.Subject{ID: "null", TenantID: "tenant-a"}
				f.seed(t, null, nil)
				tx, err = f.store.Begin(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if _, err = tx.Load(ctx, f.binding, null, false); !errors.Is(err, states.ErrUnknownState) {
					t.Fatalf("null defaulted: %v", err)
				}
				_ = tx.Rollback(ctx)
			})
			t.Run("AfterCommitFailureOutboxRetryAndClosedTx", func(t *testing.T) {
				f := setup(t, d)
				ctx := context.Background()
				s := states.Subject{ID: "one", TenantID: "tenant-a"}
				f.seed(t, s, "pending")
				tx, err := f.store.Begin(ctx)
				if err != nil {
					t.Fatal(err)
				}
				before, err := tx.Load(ctx, f.binding, s, true)
				if err != nil {
					t.Fatal(err)
				}
				if err = tx.CompareAndSwap(ctx, f.binding, s, before, "approved", nil); err != nil {
					t.Fatal(err)
				}
				entry := f.entry(s, "event-one", before)
				if err = (sqlstore.OutboxSink{Config: f.config}).AppendEvent(ctx, tx, states.Event{ID: "event-one", Type: states.TransitionCommitted, Entry: entry}); err != nil {
					t.Fatal(err)
				}
				if err = tx.AfterCommit(func(context.Context) error { return errors.New("listener unavailable") }); err != nil {
					t.Fatal(err)
				}
				err = tx.Commit(ctx)
				var post *states.PostCommitError
				if !errors.As(err, &post) {
					t.Fatalf("expected committed warning: %v", err)
				}
				if got := f.read(t, s); got.Version != 1 {
					t.Fatalf("commit undone %+v", got)
				}
				if _, err = tx.Load(ctx, f.binding, s, false); !errors.Is(err, states.ErrTransactionClosed) {
					t.Fatalf("closed transaction usable: %v", err)
				}
				if n, err := f.store.PublishPending(ctx, 10, func(context.Context, states.Event) error { return errors.New("broker unavailable") }); n != 0 || err == nil {
					t.Fatalf("publish failure %d %v", n, err)
				}
				var ids []string
				n, err := f.store.PublishPending(ctx, 10, func(_ context.Context, e states.Event) error { ids = append(ids, e.ID); return nil })
				if err != nil || n != 1 || len(ids) != 1 || ids[0] != "event-one" {
					t.Fatalf("publish %d %v %v", n, ids, err)
				}
				if n, err = f.store.PublishPending(ctx, 10, func(context.Context, states.Event) error { t.Fatal("republished acknowledged event"); return nil }); err != nil || n != 0 {
					t.Fatalf("drain %d %v", n, err)
				}
			})
		})
	}
}
