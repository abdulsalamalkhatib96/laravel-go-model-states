package integration

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	states "github.com/abdulsalamalkhatib96/laravel-go-model-states"
	"github.com/abdulsalamalkhatib96/laravel-go-model-states/sqlstore"
)

type input struct {
	Reason string
	Fail   bool
	Amount int
}

func machine(t *testing.T) *states.Machine[string, string] {
	t.Helper()
	m, err := states.Compile(states.Definition[string, string]{Name: "orders.state", Revision: 1, Initial: "pending", States: []string{"pending", "approved"}, Transitions: []states.Edge[string, string]{{From: "pending", Action: "approve", To: "approved"}, {From: "approved", Action: "reset", To: "pending"}}, Aliases: map[string]string{"queued": "pending"}})
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func TestRuntimeSQLAcceptance(t *testing.T) {
	for _, d := range databases(t) {
		t.Run(d.name, func(t *testing.T) {
			if d.dsn == "" {
				if os.Getenv("MODEL_STATES_REQUIRE_DATABASES") == "1" {
					t.Fatal("required database DSN is missing: " + d.name)
				}
				t.Skip("set MODEL_STATES_" + strings.ToUpper(d.name) + "_DSN")
			}
			for _, sameKey := range []bool{false, true} {
				t.Run(fmt.Sprintf("100_concurrent_same_key_%t", sameKey), func(t *testing.T) {
					f := setup(t, d)
					s := states.Subject{ID: "one", TenantID: "tenant-a"}
					f.seed(t, s, "pending")
					ctx := context.Background()
					m := machine(t)
					var handlers, listeners, success, replay, conflict atomic.Int64
					runtime, err := states.NewRuntime(m, f.store, f.binding, states.RuntimeOptions{History: true, Idempotency: true, EventSink: sqlstore.OutboxSink{Config: f.config}, Listener: func(context.Context, states.Event) error { listeners.Add(1); return nil }})
					if err != nil {
						t.Fatal(err)
					}
					command, err := states.NewCommand(m, "approve", states.CommandOptions[string, string, input]{Handler: func(_ context.Context, w states.Work[string, string, input]) (states.Changes, error) {
						handlers.Add(1)
						return states.Changes{"reason": w.Input.Reason}, nil
					}})
					if err != nil {
						t.Fatal(err)
					}
					var wg sync.WaitGroup
					errs := make(chan error, 100)
					for i := 0; i < 100; i++ {
						wg.Add(1)
						go func(i int) {
							defer wg.Done()
							key := fmt.Sprintf("key-%d", i)
							if sameKey {
								key = "one-key"
							}
							r, err := states.Execute(ctx, runtime, command, states.Request[input]{Subject: s, ExpectedVersion: 0, IdempotencyKey: key, Actor: states.Actor{ID: "admin"}, Input: input{Reason: "reviewed"}})
							if errors.Is(err, states.ErrVersionConflict) {
								conflict.Add(1)
								return
							}
							if err != nil {
								errs <- err
								return
							}
							if r.Status != states.Committed {
								errs <- fmt.Errorf("unexpected status %s", r.Status)
							}
							success.Add(1)
							if r.Replayed {
								replay.Add(1)
							}
						}(i)
					}
					wg.Wait()
					close(errs)
					for err := range errs {
						t.Error(err)
					}
					wantSuccess, wantReplay, wantConflict := int64(1), int64(0), int64(99)
					if sameKey {
						wantSuccess, wantReplay, wantConflict = 100, 99, 0
					}
					if success.Load() != wantSuccess || replay.Load() != wantReplay || conflict.Load() != wantConflict || handlers.Load() != 1 || listeners.Load() != 2 {
						t.Fatalf("success=%d replay=%d conflicts=%d handlers=%d listeners=%d", success.Load(), replay.Load(), conflict.Load(), handlers.Load(), listeners.Load())
					}
					h, err := runtime.History(ctx, s, states.Actor{ID: "admin"}, states.HistoryQuery{})
					if err != nil || len(h) != 1 {
						t.Fatalf("history %d %v", len(h), err)
					}
					pending, err := f.store.PendingEvents(ctx, 10)
					if err != nil || len(pending) != 2 {
						t.Fatalf("outbox %d %v", len(pending), err)
					}
				})
			}
			t.Run("RollbackGuardsAuthorizationAndExternalBoundary", func(t *testing.T) {
				f := setup(t, d)
				ctx := context.Background()
				s := states.Subject{ID: "one", TenantID: "tenant-a"}
				f.seed(t, s, "queued")
				m := machine(t)
				var events atomic.Int64
				var revoked atomic.Bool
				operational := errors.New("guard database unavailable")
				handlerErr := errors.New("handler failed after SQL write")
				r, err := states.NewRuntime(m, f.store, f.binding, states.RuntimeOptions{History: true, Idempotency: true, Authorize: func(_ context.Context, _ states.Tx, a states.Access) error {
					if a.Actor.ID != "admin" || revoked.Load() {
						return states.ErrUnauthorized
					}
					return nil
				}, Listener: func(context.Context, states.Event) error { events.Add(1); return errors.New("unreliable listener") }})
				if err != nil {
					t.Fatal(err)
				}
				c, err := states.NewCommand(m, "approve", states.CommandOptions[string, string, input]{Guards: []states.Guard[string, string, input]{func(_ context.Context, w states.Work[string, string, input]) (states.Decision, error) {
					if w.Input.Amount == 9999 {
						return states.Decision{}, operational
					}
					if w.Input.Amount < 0 {
						return states.Deny("negative_amount"), nil
					}
					return states.Allow(), nil
				}}, Handler: func(ctx context.Context, w states.Work[string, string, input]) (states.Changes, error) {
					db, err := sqlstore.SQL(w.Tx)
					if err != nil {
						return nil, err
					}
					_, err = db.ExecContext(ctx, f.bind("UPDATE "+f.quote(f.binding.Table)+" SET reason = ? WHERE tenant_id = ? AND id = ?"), "related write", w.Subject.TenantID, w.Subject.ID)
					if err != nil {
						return nil, err
					}
					if w.Input.Fail {
						return nil, handlerErr
					}
					return states.Changes{"reason": w.Input.Reason}, nil
				}})
				if err != nil {
					t.Fatal(err)
				}
				req := states.Request[input]{Subject: s, Actor: states.Actor{ID: "admin"}, ExpectedVersion: 0, IdempotencyKey: "key", Input: input{Reason: "accepted"}}
				denied := req
				denied.Input.Amount = -1
				if _, err := states.Execute(ctx, r, c, denied); !errors.Is(err, states.ErrGuardRejected) {
					t.Fatalf("denial: %v", err)
				}
				bad := req
				bad.Input.Amount = 9999
				if _, err := states.Execute(ctx, r, c, bad); !errors.Is(err, operational) || errors.Is(err, states.ErrGuardRejected) {
					t.Fatalf("operational guard: %v", err)
				}
				fail := req
				fail.Input.Fail = true
				if _, err := states.Execute(ctx, r, c, fail); !errors.Is(err, handlerErr) {
					t.Fatalf("handler failure: %v", err)
				}
				if got := f.read(t, s); got.State != "queued" || got.Version != 0 || got.Data["reason"] != nil {
					t.Fatalf("handler changed caller row: %+v", got)
				}
				tx, err := f.store.Begin(ctx)
				if err != nil {
					t.Fatal(err)
				}
				pending, err := states.ExecuteInTransaction(ctx, r, tx, c, req)
				if err != nil {
					t.Fatal(err)
				}
				if pending.Status != states.Pending || events.Load() != 0 {
					t.Fatalf("premature commit: %+v events=%d", pending, events.Load())
				}
				if err = tx.Rollback(ctx); err != nil {
					t.Fatal(err)
				}
				if got := f.read(t, s); got.Version != 0 {
					t.Fatalf("outer rollback: %+v", got)
				}
				if events.Load() != 0 {
					t.Fatal("outer rollback emitted success")
				}
				committed, err := states.Execute(ctx, r, c, req)
				if err != nil || committed.Status != states.Committed {
					t.Fatalf("listener failure undid success: %+v %v", committed, err)
				}
				if events.Load() != 2 {
					t.Fatalf("events=%d", events.Load())
				}
				reused := req
				reused.Input.Reason = "different"
				if _, err = states.Execute(ctx, r, c, reused); !errors.Is(err, states.ErrIdempotencyConflict) {
					t.Fatalf("conflicting key: %v", err)
				}
				revoked.Store(true)
				if _, err = states.Execute(ctx, r, c, req); !errors.Is(err, states.ErrUnauthorized) {
					t.Fatalf("replay bypassed authorization: %v", err)
				}
				if _, err = r.GetReceipt(ctx, s, req.Actor, "key"); !errors.Is(err, states.ErrUnauthorized) {
					t.Fatalf("receipt bypassed authorization: %v", err)
				}
			})
			t.Run("HistoryFailureRollsBackRelatedWrites", func(t *testing.T) {
				f := setup(t, d)
				ctx := context.Background()
				s := states.Subject{ID: "one", TenantID: "tenant-a"}
				f.seed(t, s, "pending")
				m := machine(t)
				r, err := states.NewRuntime(m, f.store, f.binding, states.RuntimeOptions{History: true})
				if err != nil {
					t.Fatal(err)
				}
				c, err := states.NewCommand(m, "approve", states.CommandOptions[string, string, input]{Handler: func(ctx context.Context, w states.Work[string, string, input]) (states.Changes, error) {
					db, err := sqlstore.SQL(w.Tx)
					if err != nil {
						return nil, err
					}
					_, err = db.ExecContext(ctx, f.bind("UPDATE "+f.quote(f.binding.Table)+" SET reason = ? WHERE tenant_id = ? AND id = ?"), "related write", w.Subject.TenantID, w.Subject.ID)
					return states.Changes{"reason": "approved"}, err
				}})
				if err != nil {
					t.Fatal(err)
				}
				if _, err = f.db.ExecContext(ctx, "DROP TABLE "+f.quote(f.config.HistoryTable)); err != nil {
					t.Fatal(err)
				}
				if _, err = states.Execute(ctx, r, c, states.Request[input]{Subject: s, ExpectedVersion: 0}); err == nil {
					t.Fatal("accepted failed trusted history")
				}
				if got := f.read(t, s); got.State != "pending" || got.Version != 0 || got.Data["reason"] != nil {
					t.Fatalf("history failure partial state: %+v", got)
				}
			})
		})
	}
}

func TestSameSubjectAcrossBindingsDoesNotReplayOrShareHistory(t *testing.T) {
	for _, d := range databases(t) {
		t.Run(d.name, func(t *testing.T) {
			if d.dsn == "" {
				if os.Getenv("MODEL_STATES_REQUIRE_DATABASES") == "1" {
					t.Fatal("required database DSN missing: " + d.name)
				}
				t.Skip("database DSN not configured")
			}
			f := setup(t, d)
			ctx := context.Background()
			subject := states.Subject{ID: "one", TenantID: "tenant-a"}
			f.seed(t, subject, "pending")
			other := f.binding.Clone()
			other.Table = f.binding.Table + "_other"
			q := fmt.Sprintf("CREATE TABLE %s (id VARCHAR(128) NOT NULL, tenant_id VARCHAR(128) NOT NULL, state VARCHAR(64) NULL, other_state VARCHAR(64) NOT NULL, version BIGINT NOT NULL, reason TEXT NULL, deleted_at BIGINT NULL, PRIMARY KEY (tenant_id,id))", f.quote(other.Table))
			if d.dialect == sqlstore.MySQL {
				q += " ENGINE=InnoDB"
			}
			if _, err := f.db.ExecContext(ctx, q); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _, _ = f.db.ExecContext(ctx, "DROP TABLE "+f.quote(other.Table)) })
			if _, err := f.db.ExecContext(ctx, f.bind("INSERT INTO "+f.quote(other.Table)+" (id,tenant_id,state,other_state,version) VALUES (?,?,'pending','waiting',0)"), subject.ID, subject.TenantID); err != nil {
				t.Fatal(err)
			}
			m := machine(t)
			opts := states.RuntimeOptions{History: true, Idempotency: true}
			first, err := states.NewRuntime(m, f.store, f.binding, opts)
			if err != nil {
				t.Fatal(err)
			}
			second, err := states.NewRuntime(m, f.store, other, opts)
			if err != nil {
				t.Fatal(err)
			}
			var handlers atomic.Int64
			c, err := states.NewCommand(m, "approve", states.CommandOptions[string, string, input]{Handler: func(context.Context, states.Work[string, string, input]) (states.Changes, error) {
				handlers.Add(1)
				return nil, nil
			}})
			if err != nil {
				t.Fatal(err)
			}
			req := states.Request[input]{Subject: subject, ExpectedVersion: 0, IdempotencyKey: "same-key"}
			one, err := states.Execute(ctx, first, c, req)
			if err != nil {
				t.Fatal(err)
			}
			two, err := states.Execute(ctx, second, c, req)
			if err != nil {
				t.Fatal(err)
			}
			if two.Replayed || one.TransitionID == two.TransitionID || one.BindingID == two.BindingID || handlers.Load() != 2 {
				t.Fatalf("bindings conflated: one=%+v two=%+v handlers=%d", one, two, handlers.Load())
			}
			h1, err := first.History(ctx, subject, states.Actor{}, states.HistoryQuery{})
			if err != nil {
				t.Fatal(err)
			}
			h2, err := second.History(ctx, subject, states.Actor{}, states.HistoryQuery{})
			if err != nil {
				t.Fatal(err)
			}
			if len(h1) != 1 || len(h2) != 1 || h1[0].Result.TransitionID != one.TransitionID || h2[0].Result.TransitionID != two.TransitionID {
				t.Fatalf("history conflated: %v %v", h1, h2)
			}
		})
	}
}
