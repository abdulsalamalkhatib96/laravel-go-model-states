package laravel

import (
	"context"
	"errors"
	"testing"

	states "github.com/abdulsalamalkhatib96/laravel-go-model-states"
	"github.com/abdulsalamalkhatib96/laravel-go-model-states/sqlstore"
	"go.laravel.com/db"
	"go.laravel.com/db/sqlite"
	"go.laravel.com/validation"
)

func testMachine(t testing.TB) *states.Machine[string, string] {
	t.Helper()
	m, err := states.Compile(states.Definition[string, string]{Name: "order.state", Revision: 1, Initial: "draft", States: []string{"draft", "approved", "paid"}, Terminal: []string{"paid"}, Transitions: []states.Edge[string, string]{{From: "draft", Action: "approve", To: "approved"}, {From: "approved", Action: "pay", To: "paid"}}})
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func testBinding() states.Binding {
	return states.Binding{SubjectType: "order", Table: "orders", IDColumn: "id", TenantColumn: "tenant_id", StateColumn: "state", VersionColumn: "version", DeletedAtColumn: "deleted_at", DataColumns: []string{"note"}}
}

func testDatabase(t *testing.T) (context.Context, *db.DB) {
	t.Helper()
	conn, err := db.Open(db.Config{URL: "sqlite::memory:"}, sqlite.Driver)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	ctx := conn.Context(t.Context())
	for _, query := range []string{
		"CREATE TABLE orders (id TEXT NOT NULL, tenant_id TEXT NOT NULL, state TEXT NOT NULL, version INTEGER NOT NULL, note TEXT, deleted_at TEXT, PRIMARY KEY (tenant_id,id))",
		"CREATE TABLE notes (body TEXT NOT NULL)",
		"INSERT INTO orders VALUES ('1','a','draft',0,'initial',NULL), ('1','b','draft',0,'other',NULL), ('2','a','draft',0,'deleted','2026-12-08')",
	} {
		if _, err := conn.Exec(ctx, query); err != nil {
			t.Fatal(err)
		}
	}
	if err := sqlstore.Migrate(ctx, conn, sqlstore.Config{Dialect: sqlstore.SQLite}); err != nil {
		t.Fatal(err)
	}
	return ctx, conn
}

func testRuntime(t testing.TB, m *states.Machine[string, string], options states.RuntimeOptions) *states.Runtime[string, string] {
	t.Helper()
	r, err := states.NewRuntime(m, NewStore(sqlstore.Config{}), testBinding(), options)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func request() states.Request[string] {
	return states.Request[string]{Subject: states.Subject{ID: "1", TenantID: "a"}, ExpectedVersion: 0, IdempotencyKey: "request-1", Actor: states.Actor{Type: "admin", ID: "7"}, Input: "reviewed"}
}

func readState(t *testing.T, ctx context.Context, conn *db.DB) (string, int64) {
	t.Helper()
	var state string
	var version int64
	if err := conn.QueryRowContext(ctx, "SELECT state, version FROM orders WHERE tenant_id='a' AND id='1'").Scan(&state, &version); err != nil {
		t.Fatal(err)
	}
	return state, version
}

func TestNativeExecuteReplayAndHistory(t *testing.T) {
	ctx, conn := testDatabase(t)
	m := testMachine(t)
	calls, events := 0, 0
	r := testRuntime(t, m, states.RuntimeOptions{History: true, Idempotency: true, Listener: func(context.Context, states.Event) error { events++; return nil }})
	command, err := states.NewCommand(m, "approve", states.CommandOptions[string, string, string]{Handler: func(ctx context.Context, w states.Work[string, string, string]) (states.Changes, error) {
		calls++
		_, err := db.Exec(ctx, "INSERT INTO notes VALUES (?)", w.Input)
		return states.Changes{"note": w.Input}, err
	}})
	if err != nil {
		t.Fatal(err)
	}
	first, err := states.Execute(ctx, r, command, request())
	if err != nil {
		t.Fatal(err)
	}
	if first.Status != states.Committed || first.NewVersion != 1 || first.Replayed {
		t.Fatalf("unexpected result %+v", first)
	}
	replay, err := states.Execute(ctx, r, command, request())
	if err != nil {
		t.Fatal(err)
	}
	if !replay.Replayed || replay.TransitionID != first.TransitionID || calls != 1 || events != 2 {
		t.Fatalf("replay=%+v calls=%d events=%d", replay, calls, events)
	}
	if state, version := readState(t, ctx, conn); state != "approved" || version != 1 {
		t.Fatalf("%s %d", state, version)
	}
	history, err := r.History(ctx, request().Subject, request().Actor, states.HistoryQuery{Limit: 10})
	if err != nil || len(history) != 1 {
		t.Fatalf("history %v %v", history, err)
	}
	other := request()
	other.Subject.TenantID = "b"
	if _, err := r.GetReceipt(ctx, other.Subject, other.Actor, other.IdempotencyKey); !errors.Is(err, states.ErrNotFound) {
		t.Fatalf("cross-tenant receipt: %v", err)
	}
}

func TestNativeExternalCommitAndRollback(t *testing.T) {
	for _, rollback := range []bool{false, true} {
		t.Run(map[bool]string{false: "commit", true: "rollback"}[rollback], func(t *testing.T) {
			ctx, conn := testDatabase(t)
			m := testMachine(t)
			events := 0
			r := testRuntime(t, m, states.RuntimeOptions{History: true, Idempotency: true, Listener: func(context.Context, states.Event) error { events++; return nil }})
			command, _ := states.NewCommand(m, "approve", states.CommandOptions[string, string, string]{})
			cause := errors.New("outer rollback")
			err := db.Transaction(ctx, func(txCtx context.Context) error {
				joined, err := NewStore(sqlstore.Config{}).Join(txCtx)
				if err != nil {
					return err
				}
				result, err := states.ExecuteInTransaction(txCtx, r, joined, command, request())
				if err != nil {
					return err
				}
				if result.Status != states.Pending || events != 0 {
					t.Fatalf("premature commit result %+v events %d", result, events)
				}
				if rollback {
					return cause
				}
				return nil
			})
			if rollback {
				if !errors.Is(err, cause) {
					t.Fatal(err)
				}
				if s, v := readState(t, ctx, conn); s != "draft" || v != 0 || events != 0 {
					t.Fatalf("rollback: %s %d events %d", s, v, events)
				}
			} else {
				if err != nil {
					t.Fatal(err)
				}
				if s, v := readState(t, ctx, conn); s != "approved" || v != 1 || events != 2 {
					t.Fatalf("commit: %s %d events %d", s, v, events)
				}
			}
		})
	}
}

func TestNativeSavepointFailureDiscardsWritesAndCallbacks(t *testing.T) {
	ctx, conn := testDatabase(t)
	m := testMachine(t)
	callbacks := 0
	cause := errors.New("handler failed")
	r := testRuntime(t, m, states.RuntimeOptions{History: true, Idempotency: true})
	command, _ := states.NewCommand(m, "approve", states.CommandOptions[string, string, string]{Handler: func(ctx context.Context, w states.Work[string, string, string]) (states.Changes, error) {
		if err := w.Tx.AfterCommit(func(context.Context) error { callbacks++; return nil }); err != nil {
			return nil, err
		}
		if _, err := db.Exec(ctx, "INSERT INTO notes VALUES ('rolled back')"); err != nil {
			return nil, err
		}
		return nil, cause
	}})
	err := db.Transaction(ctx, func(txCtx context.Context) error {
		joined, err := NewStore(sqlstore.Config{}).Join(txCtx)
		if err != nil {
			return err
		}
		if _, err := states.ExecuteInTransaction(txCtx, r, joined, command, request()); !errors.Is(err, cause) {
			t.Fatalf("expected handler failure, got %v", err)
		}
		_, err = db.Exec(txCtx, "INSERT INTO notes VALUES ('outer survived')")
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if s, v := readState(t, ctx, conn); s != "draft" || v != 0 || callbacks != 0 {
		t.Fatalf("partial result: %s %d callbacks %d", s, v, callbacks)
	}
	var count int
	if err := conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM notes").Scan(&count); err != nil || count != 1 {
		t.Fatalf("notes %d %v", count, err)
	}
}

func TestNativeListenerErrorKeepsCommittedResult(t *testing.T) {
	ctx, conn := testDatabase(t)
	m := testMachine(t)
	reported := 0
	r := testRuntime(t, m, states.RuntimeOptions{History: true, Idempotency: true, Listener: func(context.Context, states.Event) error { return errors.New("listener failed") }, ListenerError: func(context.Context, states.Event, error) { reported++ }})
	command, _ := states.NewCommand(m, "approve", states.CommandOptions[string, string, string]{})
	result, err := states.Execute(ctx, r, command, request())
	if err != nil || result.Status != states.Committed || result.AfterCommitError == nil || reported != 2 {
		t.Fatalf("%+v %v reported=%d", result, err, reported)
	}
	if s, v := readState(t, ctx, conn); s != "approved" || v != 1 {
		t.Fatalf("%s %d", s, v)
	}
}

func TestNativeTransactionOwnershipAndDialect(t *testing.T) {
	ctx, _ := testDatabase(t)
	store := NewStore(sqlstore.Config{})
	if _, err := store.Join(ctx); !errors.Is(err, states.ErrUnsupportedCapability) {
		t.Fatal(err)
	}
	if _, err := store.Begin(context.Background()); !errors.Is(err, states.ErrUnsupportedCapability) {
		t.Fatal(err)
	}
	if _, err := NewStore(sqlstore.Config{Dialect: sqlstore.Postgres}).Begin(ctx); !errors.Is(err, states.ErrUnsupportedCapability) {
		t.Fatal(err)
	}
	if err := db.Transaction(ctx, func(txCtx context.Context) error {
		_, err := store.Begin(txCtx)
		if !errors.Is(err, states.ErrUnsupportedCapability) {
			t.Fatalf("nested Begin: %v", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	tx, err := store.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(tx.Context(), "UPDATE orders SET note='uncommitted' WHERE tenant_id='a' AND id='1'"); err != nil {
		t.Fatal(err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if err := tx.Commit(canceled); !errors.Is(err, context.Canceled) || errors.Is(err, states.ErrOutcomeUnknown) {
		t.Fatalf("pre-commit cancellation incorrectly ambiguous: %v", err)
	}
	var note string
	if err := db.From(ctx).QueryRowContext(ctx, "SELECT note FROM orders WHERE tenant_id='a' AND id='1'").Scan(&note); err != nil || note != "initial" {
		t.Fatalf("canceled commit persisted %q %v", note, err)
	}
}

func TestModelQueriesDefaultsAndValidation(t *testing.T) {
	ctx, _ := testDatabase(t)
	m := testMachine(t)
	model, err := BindModel(m, testBinding())
	if err != nil {
		t.Fatal(err)
	}
	var value string
	if err := model.InitializeNew(&value); err != nil || value != "draft" {
		t.Fatalf("initial %q %v", value, err)
	}
	value = "unknown"
	if err := model.InitializeNew(&value); !errors.Is(err, states.ErrUnknownState) {
		t.Fatal(err)
	}
	if _, err := model.Query(""); !errors.Is(err, states.ErrInvalidRequest) {
		t.Fatal(err)
	}
	q, err := model.WhereStates("a", "draft")
	if err != nil {
		t.Fatal(err)
	}
	count, err := q.Count(ctx)
	if err != nil || count != 1 {
		t.Fatalf("scoped count %d %v", count, err)
	}
	if _, err := model.WhereStates("a", "unknown"); !errors.Is(err, states.ErrUnknownState) {
		t.Fatal(err)
	}
	for _, test := range []struct {
		value string
		valid bool
	}{{"draft", true}, {"approved", true}, {"unknown", false}} {
		err := StateRule(m).Validate(ctx, validation.Field{Value: test.value, Present: true})
		if (err == nil) != test.valid {
			t.Fatalf("state rule %q: %v", test.value, err)
		}
	}
	if err := ActionFromRule(m, "draft").Validate(ctx, validation.Field{Value: "pay", Present: true}); err == nil {
		t.Fatal("graph-invalid action allowed")
	}
	if err := ActionRule(m).Validate(ctx, validation.Field{Value: "pay", Present: true}); err != nil {
		t.Fatal(err)
	}
}

func TestNativeClosedTransactionRejectsCallbacks(t *testing.T) {
	ctx, conn := testDatabase(t)
	store := NewStore(sqlstore.Config{})
	called := 0
	tx, err := store.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := tx.AfterCommit(func(context.Context) error { called++; return nil }); !errors.Is(err, states.ErrTransactionClosed) {
		t.Fatalf("closed owned callback: %v", err)
	}
	var joined states.Tx
	if err := db.Transaction(ctx, func(txCtx context.Context) error { var err error; joined, err = store.Join(txCtx); return err }); err != nil {
		t.Fatal(err)
	}
	if err := joined.AfterCommit(func(context.Context) error { called++; return nil }); !errors.Is(err, states.ErrTransactionClosed) {
		t.Fatalf("closed joined callback: %v", err)
	}
	// A released savepoint's callbacks would normally forward to its parent in
	// Laravel. A closed states.Tx must reject that use too.
	outer, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer outer.Rollback(ctx)
	child, err := outer.Begin(outer.Context(ctx))
	if err != nil {
		t.Fatal(err)
	}
	joined, err = store.Join(child.Context(ctx))
	if err != nil {
		t.Fatal(err)
	}
	if err := child.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := joined.AfterCommit(func(context.Context) error { called++; return nil }); !errors.Is(err, states.ErrTransactionClosed) {
		t.Fatalf("released joined callback: %v", err)
	}
	if err := outer.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if called != 0 {
		t.Fatalf("closed callbacks ran: %d", called)
	}
}

func TestNativeFailedSavepointCleanupDoomsParent(t *testing.T) {
	ctx, conn := testDatabase(t)
	m := testMachine(t)
	r := testRuntime(t, m, states.RuntimeOptions{Idempotency: true})
	command, _ := states.NewCommand(m, "approve", states.CommandOptions[string, string, string]{Handler: func(ctx context.Context, _ states.Work[string, string, string]) (states.Changes, error) {
		// SQLite rolls back the entire SQL transaction on this constraint error,
		// so the adapter's subsequent savepoint rollback must fail and be surfaced.
		_, err := db.Exec(ctx, "INSERT OR ROLLBACK INTO orders (id,tenant_id,state,version) VALUES ('1','a','draft',0)")
		return nil, err
	}})
	native, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer native.Rollback(ctx)
	joined, err := NewStore(sqlstore.Config{}).Join(native.Context(ctx))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := states.ExecuteInTransaction(native.Context(ctx), r, joined, command, request()); !errors.Is(err, states.ErrTransactionDoomed) {
		t.Fatalf("missing cleanup failure: %v", err)
	}
	if _, err := joined.Load(native.Context(ctx), testBinding(), request().Subject, false); !errors.Is(err, states.ErrTransactionDoomed) {
		t.Fatalf("doomed parent reused: %v", err)
	}
	if err := native.Commit(ctx); err == nil {
		t.Fatal("doomed native transaction committed")
	}
	if s, v := readState(t, ctx, conn); s != "draft" || v != 0 {
		t.Fatalf("partial transition %s %d", s, v)
	}
}

func TestNativeOperationCancellationRollsBackOnlySavepoint(t *testing.T) {
	ctx, conn := testDatabase(t)
	m := testMachine(t)
	r := testRuntime(t, m, states.RuntimeOptions{Idempotency: true})
	native, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer native.Rollback(ctx)
	joined, err := NewStore(sqlstore.Config{}).Join(native.Context(ctx))
	if err != nil {
		t.Fatal(err)
	}
	operation, cancel := context.WithCancel(native.Context(ctx))
	defer cancel()
	var observed error
	command, _ := states.NewCommand(m, "approve", states.CommandOptions[string, string, string]{Handler: func(workCtx context.Context, _ states.Work[string, string, string]) (states.Changes, error) {
		if _, err := db.Exec(workCtx, "INSERT INTO notes VALUES ('canceled')"); err != nil {
			return nil, err
		}
		cancel()
		observed = workCtx.Err()
		return states.Changes{"note": "must roll back"}, nil
	}})
	if _, err := states.ExecuteInTransaction(operation, r, joined, command, request()); !errors.Is(err, context.Canceled) {
		t.Fatalf("operation cancellation lost: %v", err)
	}
	if !errors.Is(observed, context.Canceled) {
		t.Fatalf("handler received wrong context: %v", observed)
	}
	if _, err := db.Exec(native.Context(ctx), "INSERT INTO notes VALUES ('outer survives')"); err != nil {
		t.Fatalf("outer transaction canceled: %v", err)
	}
	if err := native.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if s, v := readState(t, ctx, conn); s != "draft" || v != 0 {
		t.Fatalf("canceled transition persisted %s %d", s, v)
	}
	var count int
	if err := conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM notes").Scan(&count); err != nil || count != 1 {
		t.Fatalf("notes %d %v", count, err)
	}
}

func TestNativePostCommitContextOutlivesSavepoint(t *testing.T) {
	ctx, _ := testDatabase(t)
	m := testMachine(t)
	calls := 0
	r := testRuntime(t, m, states.RuntimeOptions{Idempotency: true, Listener: func(callback context.Context, _ states.Event) error {
		calls++
		if callback.Err() != nil {
			t.Errorf("callback inherited finished savepoint cancellation: %v", callback.Err())
		}
		if db.InTransaction(callback) {
			t.Error("callback still carries transaction")
		}
		return nil
	}})
	command, _ := states.NewCommand(m, "approve", states.CommandOptions[string, string, string]{})
	if err := db.Transaction(ctx, func(txCtx context.Context) error {
		joined, err := NewStore(sqlstore.Config{}).Join(txCtx)
		if err != nil {
			return err
		}
		_, err = states.ExecuteInTransaction(txCtx, r, joined, command, request())
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if calls != 2 {
		t.Fatalf("callback count %d", calls)
	}
}
