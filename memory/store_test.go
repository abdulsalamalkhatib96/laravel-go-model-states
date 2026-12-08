package memory

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	states "github.com/abdulsalamalkhatib96/laravel-go-model-states"
)

func fixture(t *testing.T) (*Store, states.Binding, states.Subject) {
	t.Helper()
	s := New()
	b := states.Binding{SubjectType: "order", Table: "orders", IDColumn: "id", TenantColumn: "tenant_id", StateColumn: "state", VersionColumn: "version", DataColumns: []string{"notes", "count"}}
	sub := states.Subject{ID: "1", TenantID: "a"}
	if err := s.Put(b, sub, states.Record{State: "draft", Version: 1, Data: map[string]any{"notes": map[string]any{"tags": []string{"original"}}, "count": int64(1)}}); err != nil {
		t.Fatal(err)
	}
	return s, b, sub
}

func begin(t *testing.T, s *Store) states.Transaction {
	t.Helper()
	tx, err := s.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
	return tx
}

func TestCommitRollbackAndIsolation(t *testing.T) {
	s, b, sub := fixture(t)
	ctx := context.Background()
	tx := begin(t, s)
	r, err := tx.Load(ctx, b, sub, true)
	if err != nil {
		t.Fatal(err)
	}
	r.Data["notes"].(map[string]any)["tags"].([]string)[0] = "mutated"
	if err := tx.CompareAndSwap(ctx, b, sub, r, "paid", states.Changes{"count": int64(2)}); err != nil {
		t.Fatal(err)
	}
	before, _ := s.Get(b, sub)
	if before.State != "draft" || before.Data["notes"].(map[string]any)["tags"].([]string)[0] != "original" {
		t.Fatalf("dirty read: %#v", before)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	after, _ := s.Get(b, sub)
	if after.State != "draft" || after.Version != 1 {
		t.Fatalf("rollback leaked: %#v", after)
	}
	tx = begin(t, s)
	r, _ = tx.Load(ctx, b, sub, true)
	if err := tx.CompareAndSwap(ctx, b, sub, r, "paid", nil); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	after, _ = s.Get(b, sub)
	if after.State != "paid" || after.Version != 2 {
		t.Fatalf("commit missing: %#v", after)
	}
	if _, err := tx.Load(ctx, b, sub, true); !errors.Is(err, states.ErrTransactionClosed) {
		t.Fatalf("closed use: %v", err)
	}
}

func TestRowLocksAllowIndependentRowsAndCancellation(t *testing.T) {
	s, b, sub := fixture(t)
	ctx := context.Background()
	other := states.Subject{ID: "2", TenantID: "a"}
	if err := s.Put(b, other, states.Record{State: "draft", Version: 1}); err != nil {
		t.Fatal(err)
	}
	first := begin(t, s)
	if _, err := first.Load(ctx, b, sub, true); err != nil {
		t.Fatal(err)
	}
	independent := begin(t, s)
	if _, err := independent.Load(ctx, b, other, true); err != nil {
		t.Fatal(err)
	}
	if err := independent.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	waitCtx, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	waiter, err := s.Begin(waitCtx)
	if err != nil {
		t.Fatal(err)
	}
	defer waiter.Rollback(ctx)
	if _, err = waiter.Load(waitCtx, b, sub, true); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("wait cancellation: %v", err)
	}
}

func TestAtomicRollbackRestoresRowsReceiptsHistoryCallbacks(t *testing.T) {
	s, b, sub := fixture(t)
	ctx := context.Background()
	tx := begin(t, s)
	var callbacks int
	boom := errors.New("handler failed")
	err := tx.Atomic(ctx, func(inner states.Tx) error {
		r, err := inner.Load(ctx, b, sub, true)
		if err != nil {
			return err
		}
		if err := inner.CompareAndSwap(ctx, b, sub, r, "paid", nil); err != nil {
			return err
		}
		result := states.Result{BindingID: b.Identity(), TransitionID: "x", SubjectType: b.SubjectType, Subject: sub, StateField: b.StateColumn, From: "draft", To: "paid", PreviousVersion: 1, NewVersion: 2}
		if err := inner.SaveReceipt(ctx, b, sub, states.Receipt{Key: "x", Fingerprint: "digest", Result: result}); err != nil {
			return err
		}
		if err := inner.AppendHistory(ctx, states.HistoryEntry{Result: result}); err != nil {
			return err
		}
		if err := inner.AfterCommit(func(context.Context) error { callbacks++; return nil }); err != nil {
			return err
		}
		return boom
	})
	if !errors.Is(err, boom) {
		t.Fatal(err)
	}
	r, err := tx.Load(ctx, b, sub, true)
	if err != nil || r.State != "draft" || r.Version != 1 {
		t.Fatalf("savepoint row: %#v %v", r, err)
	}
	if _, found, err := tx.FindReceipt(ctx, b, sub, "x"); err != nil || found {
		t.Fatalf("savepoint receipt: %t %v", found, err)
	}
	h, err := tx.History(ctx, b, sub, states.HistoryQuery{Limit: 10})
	if err != nil || len(h) != 0 {
		t.Fatalf("savepoint history: %#v %v", h, err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if callbacks != 0 {
		t.Fatal("rolled back callback ran")
	}
}

func TestAtomicPanicRestoresAndRepanics(t *testing.T) {
	s, b, sub := fixture(t)
	ctx := context.Background()
	tx := begin(t, s)
	func() {
		defer func() {
			if recover() != "boom" {
				t.Fatal("panic not preserved")
			}
		}()
		_ = tx.Atomic(ctx, func(inner states.Tx) error {
			r, _ := inner.Load(ctx, b, sub, true)
			if err := inner.CompareAndSwap(ctx, b, sub, r, "paid", nil); err != nil {
				t.Fatal(err)
			}
			panic("boom")
		})
	}()
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	r, _ := s.Get(b, sub)
	if r.State != "draft" {
		t.Fatal("panicked savepoint committed")
	}
}

func TestMultiStateFieldsShareVersion(t *testing.T) {
	s, b, sub := fixture(t)
	other := b
	other.StateColumn = "fulfillment_state"
	if err := s.Put(other, sub, states.Record{State: "unshipped", Version: 1}); err != nil {
		t.Fatal(err)
	}
	tx := begin(t, s)
	ctx := context.Background()
	payment, _ := tx.Load(ctx, b, sub, true)
	shipping, _ := tx.Load(ctx, other, sub, true)
	if err := tx.CompareAndSwap(ctx, b, sub, payment, "paid", nil); err != nil {
		t.Fatal(err)
	}
	if err := tx.CompareAndSwap(ctx, other, sub, shipping, "shipped", nil); !errors.Is(err, states.ErrVersionConflict) {
		t.Fatalf("stale second field: %v", err)
	}
	shipping, _ = tx.Load(ctx, other, sub, true)
	if shipping.Version != 2 {
		t.Fatalf("version not shared: %#v", shipping)
	}
	if err := tx.CompareAndSwap(ctx, other, sub, shipping, "shipped", nil); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	payment, _ = s.Get(b, sub)
	shipping, _ = s.Get(other, sub)
	if payment.State != "paid" || shipping.State != "shipped" || payment.Version != 3 || shipping.Version != 3 {
		t.Fatalf("multi-state: %#v %#v", payment, shipping)
	}
}

func TestHistoryReceiptScopeAndDeepCopy(t *testing.T) {
	s, b, sub := fixture(t)
	ctx := context.Background()
	tx := begin(t, s)
	_, _ = tx.Load(ctx, b, sub, true)
	for version := int64(2); version <= 4; version++ {
		r := states.Result{BindingID: b.Identity(), TransitionID: string(rune('a' + version)), SubjectType: b.SubjectType, Subject: sub, StateField: b.StateColumn, NewVersion: version}
		if err := tx.AppendHistory(ctx, states.HistoryEntry{Result: r, Metadata: map[string]string{"safe": "value"}}); err != nil {
			t.Fatal(err)
		}
	}
	receiptResult := states.Result{BindingID: b.Identity(), SubjectType: b.SubjectType, Subject: sub, StateField: b.StateColumn}
	if err := tx.SaveReceipt(ctx, b, sub, states.Receipt{Key: "key", Fingerprint: "one", Result: receiptResult}); err != nil {
		t.Fatal(err)
	}
	if err := tx.SaveReceipt(ctx, b, sub, states.Receipt{Key: "key", Fingerprint: "two", Result: receiptResult}); !errors.Is(err, states.ErrIdempotencyConflict) {
		t.Fatalf("duplicate receipt: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	tx = begin(t, s)
	h, err := tx.History(ctx, b, sub, states.HistoryQuery{Limit: 1, BeforeVersion: 4})
	if err != nil || len(h) != 1 || h[0].Result.NewVersion != 3 {
		t.Fatalf("keyset: %#v %v", h, err)
	}
	h[0].Metadata["safe"] = "mutated"
	h2, _ := tx.History(ctx, b, sub, states.HistoryQuery{Limit: 1, BeforeVersion: 4})
	if h2[0].Metadata["safe"] != "value" {
		t.Fatal("history aliases caller map")
	}
	other := states.Subject{ID: sub.ID, TenantID: "other"}
	if _, _, err := tx.FindReceipt(ctx, b, other, "key"); !errors.Is(err, states.ErrNotFound) {
		t.Fatalf("tenant receipt: %v", err)
	}
}

func TestCallbackFailureIsPostCommit(t *testing.T) {
	s, b, sub := fixture(t)
	tx := begin(t, s)
	ctx := context.Background()
	r, _ := tx.Load(ctx, b, sub, true)
	if err := tx.CompareAndSwap(ctx, b, sub, r, "paid", nil); err != nil {
		t.Fatal(err)
	}
	var called int
	_ = tx.AfterCommit(func(context.Context) error { called++; panic("listener") })
	_ = tx.AfterCommit(func(context.Context) error { called++; return errors.New("another listener") })
	err := tx.Commit(ctx)
	var post *states.PostCommitError
	if !errors.As(err, &post) {
		t.Fatalf("post commit error: %v", err)
	}
	r, _ = s.Get(b, sub)
	if r.State != "paid" || called != 2 {
		t.Fatalf("callback rollback/retry: %#v %d", r, called)
	}
}

func TestCompetingCAS(t *testing.T) {
	s, b, sub := fixture(t)
	ctx := context.Background()
	var wg sync.WaitGroup
	var mu sync.Mutex
	success := 0
	conflicts := 0
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tx, err := s.Begin(ctx)
			if err != nil {
				t.Error(err)
				return
			}
			defer tx.Rollback(ctx)
			r, err := tx.Load(ctx, b, sub, true)
			if err != nil {
				t.Error(err)
				return
			}
			r.Version = 1
			err = tx.CompareAndSwap(ctx, b, sub, r, "paid", nil)
			if err == nil {
				err = tx.Commit(ctx)
			}
			mu.Lock()
			defer mu.Unlock()
			if err == nil {
				success++
			} else if errors.Is(err, states.ErrVersionConflict) {
				conflicts++
			} else {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if success != 1 || conflicts != 99 {
		t.Fatalf("CAS outcomes %d successful, %d conflicts", success, conflicts)
	}
}

func TestAtomicChildCannotOutliveScope(t *testing.T) {
	s, b, sub := fixture(t)
	ctx := context.Background()
	tx := begin(t, s)
	var captured states.Tx
	if err := tx.Atomic(ctx, func(child states.Tx) error {
		captured = child
		_, err := child.Load(ctx, b, sub, true)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := captured.AfterCommit(func(context.Context) error { t.Error("expired callback ran"); return nil }); !errors.Is(err, states.ErrTransactionClosed) {
		t.Fatalf("expired AfterCommit: %v", err)
	}
	if _, err := captured.Load(ctx, b, sub, true); !errors.Is(err, states.ErrTransactionClosed) {
		t.Fatalf("expired Load: %v", err)
	}
	if err := captured.Atomic(ctx, func(states.Tx) error { t.Error("expired atomic callback ran"); return nil }); !errors.Is(err, states.ErrTransactionClosed) {
		t.Fatalf("expired Atomic: %v", err)
	}
	if _, err := tx.Load(ctx, b, sub, true); err != nil {
		t.Fatalf("outer stopped working: %v", err)
	}
}

func TestAtomicOperationCancellationRollsBackOnlyChild(t *testing.T) {
	for _, deadline := range []bool{false, true} {
		t.Run(map[bool]string{false: "cancel", true: "deadline"}[deadline], func(t *testing.T) {
			s, b, sub := fixture(t)
			tx := begin(t, s)
			var operation context.Context
			var cancel context.CancelFunc
			if deadline {
				operation, cancel = context.WithTimeout(context.Background(), 10*time.Millisecond)
			} else {
				operation, cancel = context.WithCancel(context.Background())
			}
			defer cancel()
			var captured states.Tx
			err := tx.Atomic(operation, func(child states.Tx) error {
				captured = child
				r, err := child.Load(child.Context(), b, sub, true)
				if err != nil {
					return err
				}
				if err := child.CompareAndSwap(child.Context(), b, sub, r, "paid", nil); err != nil {
					return err
				}
				if !deadline {
					cancel()
				}
				select {
				case <-child.Context().Done():
				case <-time.After(time.Second):
					t.Fatal("child lost operation cancellation")
				}
				return nil
			})
			want := context.Canceled
			if deadline {
				want = context.DeadlineExceeded
			}
			if !errors.Is(err, want) {
				t.Fatalf("cancellation=%v want %v", err, want)
			}
			if _, err := captured.Load(context.Background(), b, sub, true); !errors.Is(err, states.ErrTransactionClosed) {
				t.Fatalf("failed scope reused: %v", err)
			}
			r, err := tx.Load(context.Background(), b, sub, true)
			if err != nil || r.State != "draft" || r.Version != 1 {
				t.Fatalf("outer state %#v %v", r, err)
			}
			if err := tx.CompareAndSwap(context.Background(), b, sub, r, "paid", nil); err != nil {
				t.Fatal(err)
			}
			if err := tx.Commit(context.Background()); err != nil {
				t.Fatalf("outer cannot commit: %v", err)
			}
		})
	}
}

func TestDistinctBindingsCannotShareReceiptsOrHistory(t *testing.T) {
	s, b, sub := fixture(t)
	other := b
	other.Table = "other_orders"
	if err := s.Put(other, sub, states.Record{State: "draft", Version: 1}); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	tx := begin(t, s)
	for i, binding := range []states.Binding{b, other} {
		if _, err := tx.Load(ctx, binding, sub, true); err != nil {
			t.Fatal(err)
		}
		result := states.Result{BindingID: binding.Identity(), SubjectType: binding.SubjectType, Subject: sub, StateField: binding.StateColumn, TransitionID: fmt.Sprintf("binding-%d", i), NewVersion: 2}
		if err := tx.SaveReceipt(ctx, binding, sub, states.Receipt{Key: "same-key", Fingerprint: "same", Result: result}); err != nil {
			t.Fatal(err)
		}
		if err := tx.AppendHistory(ctx, states.HistoryEntry{Result: result}); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	tx = begin(t, s)
	for _, binding := range []states.Binding{b, other} {
		receipt, found, err := tx.FindReceipt(ctx, binding, sub, "same-key")
		if err != nil || !found || receipt.Result.BindingID != binding.Identity() {
			t.Fatalf("receipt %#v %v", receipt, err)
		}
		history, err := tx.History(ctx, binding, sub, states.HistoryQuery{})
		if err != nil || len(history) != 1 || history[0].Result.BindingID != binding.Identity() {
			t.Fatalf("history %#v %v", history, err)
		}
	}
	wrong := states.Result{BindingID: other.Identity(), SubjectType: b.SubjectType, Subject: sub, StateField: b.StateColumn}
	if err := tx.SaveReceipt(ctx, b, sub, states.Receipt{Key: "wrong", Fingerprint: "same", Result: wrong}); !errors.Is(err, states.ErrInvalidRequest) {
		t.Fatalf("accepted mismatched binding: %v", err)
	}
}
