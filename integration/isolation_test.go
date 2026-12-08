package integration

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"sync/atomic"
	"testing"

	states "github.com/abdulsalamalkhatib96/laravel-go-model-states"
	"github.com/abdulsalamalkhatib96/laravel-go-model-states/sqlstore"
)

func TestSQLiteImmediateAvoidsNoOpUpdateTriggers(t *testing.T) {
	for _, immediate := range []bool{false, true} {
		t.Run(fmt.Sprintf("immediate_%t", immediate), func(t *testing.T) {
			d := databases(t)[0]
			if immediate {
				d.dsn += "&_txlock=immediate"
			}
			f := setup(t, d)
			f.config.SQLiteImmediate = immediate
			var err error
			f.store, err = sqlstore.New(f.db, f.config)
			if err != nil {
				t.Fatal(err)
			}
			s := states.Subject{ID: "one", TenantID: "tenant-a"}
			f.seed(t, s, "pending")
			ctx := context.Background()
			countTable := f.binding.Table + "_counts"
			q := "CREATE TABLE " + f.quote(countTable) + " (count INTEGER NOT NULL)"
			if _, err = f.db.ExecContext(ctx, q); err != nil {
				t.Fatal(err)
			}
			if _, err = f.db.ExecContext(ctx, "INSERT INTO "+f.quote(countTable)+" (count) VALUES (0)"); err != nil {
				t.Fatal(err)
			}
			q = "CREATE TRIGGER " + f.quote(f.binding.Table+"_trigger") + " AFTER UPDATE ON " + f.quote(f.binding.Table) + " BEGIN UPDATE " + f.quote(countTable) + " SET count = count + 1; END"
			if _, err = f.db.ExecContext(ctx, q); err != nil {
				t.Fatal(err)
			}
			tx, err := f.store.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback(ctx)
			before, err := tx.Load(ctx, f.binding, s, true)
			if err != nil {
				t.Fatal(err)
			}
			if err = tx.CompareAndSwap(ctx, f.binding, s, before, "approved", nil); err != nil {
				t.Fatal(err)
			}
			if err = tx.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			var count int
			if err = f.db.QueryRowContext(ctx, "SELECT count FROM "+f.quote(countTable)).Scan(&count); err != nil {
				t.Fatal(err)
			}
			want := 2
			if immediate {
				want = 1
			}
			if count != want {
				t.Fatalf("update trigger calls=%d want=%d", count, want)
			}
		})
	}
}

func TestMySQLReceiptUsesCurrentReadAfterExistingSnapshot(t *testing.T) {
	d := database{"mysql", sqlstore.MySQL, "mysql", os.Getenv("MODEL_STATES_MYSQL_DSN")}
	if d.dsn == "" {
		if os.Getenv("MODEL_STATES_REQUIRE_DATABASES") == "1" {
			t.Fatal("required MySQL DSN missing")
		}
		t.Skip("set MODEL_STATES_MYSQL_DSN")
	}
	f := setup(t, d)
	ctx := context.Background()
	s := states.Subject{ID: "one", TenantID: "tenant-a"}
	f.seed(t, s, "pending")
	outer, err := f.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		t.Fatal(err)
	}
	defer outer.Rollback()
	var count int
	// Start the consistent-read snapshot before another transaction commits.
	if err = outer.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+f.quote(f.binding.Table)).Scan(&count); err != nil {
		t.Fatal(err)
	}
	var handlers, events atomic.Int64
	if _, err = f.transition(ctx, s, "winning-key", 0, &handlers, &events); err != nil {
		t.Fatal(err)
	}
	if err = outer.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+f.quote(f.config.ReceiptsTable)).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("test did not establish an old snapshot: receipts=%d", count)
	}
	session, err := sqlstore.Bind(ctx, outer, f.config, sqlstore.Hooks{
		Atomic: func(childCtx context.Context, fn func(context.Context, sqlstore.DBTX) error) error {
			return fn(childCtx, outer)
		},
		AfterCommit: func(context.Context, func(context.Context) error) error { return nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	current, err := session.Load(ctx, f.binding, s, true)
	if err != nil {
		t.Fatal(err)
	}
	if current.Version != 1 {
		t.Fatalf("current model read version=%d", current.Version)
	}
	receipt, found, err := session.FindReceipt(ctx, f.binding, s, "winning-key")
	if err != nil || !found {
		t.Fatalf("receipt hidden by old snapshot: found=%t err=%v", found, err)
	}
	if receipt.Result.NewVersion != 1 || receipt.Result.Status != states.Committed {
		t.Fatalf("receipt=%+v", receipt)
	}
}

func TestOperationCancellationRollsBackOnlyItsSavepoint(t *testing.T) {
	for _, d := range databases(t) {
		t.Run(d.name, func(t *testing.T) {
			if d.dsn == "" {
				if os.Getenv("MODEL_STATES_REQUIRE_DATABASES") == "1" {
					t.Fatal("required database DSN missing: " + d.name)
				}
				t.Skip("database DSN not configured")
			}
			f := setup(t, d)
			outerCtx := context.Background()
			s := states.Subject{ID: "one", TenantID: "tenant-a"}
			f.seed(t, s, "pending")
			tx, err := f.store.Begin(outerCtx)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback(outerCtx)
			op, cancel := context.WithCancel(outerCtx)
			defer cancel()
			err = tx.Atomic(op, func(child states.Tx) error {
				before, err := child.Load(child.Context(), f.binding, s, true)
				if err != nil {
					return err
				}
				if err = child.CompareAndSwap(child.Context(), f.binding, s, before, "approved", nil); err != nil {
					return err
				}
				cancel()
				<-child.Context().Done()
				if child.Context().Err() != context.Canceled {
					t.Fatalf("operation context ignored cancellation: %v", child.Context().Err())
				}
				return nil
			})
			if err != context.Canceled {
				t.Fatalf("operation cancellation=%v", err)
			}
			before, err := tx.Load(outerCtx, f.binding, s, true)
			if err != nil {
				t.Fatalf("outer not usable after operation rollback: %v", err)
			}
			if before.State != "pending" || before.Version != 0 {
				t.Fatalf("canceled operation persisted: %+v", before)
			}
			if err = tx.CompareAndSwap(outerCtx, f.binding, s, before, "approved", nil); err != nil {
				t.Fatal(err)
			}
			if err = tx.Commit(outerCtx); err != nil {
				t.Fatal(err)
			}
		})
	}
}
