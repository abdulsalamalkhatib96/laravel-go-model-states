package states_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	states "github.com/abdulsalamalkhatib96/laravel-go-model-states"
	"github.com/abdulsalamalkhatib96/laravel-go-model-states/memory"
)

type paymentState string
type paymentAction string
type approveInput struct {
	Note string
	Tags map[string][]string
}

var paymentBinding = states.Binding{SubjectType: "withdrawal", Table: "withdrawals", IDColumn: "id", TenantColumn: "tenant_id", StateColumn: "state", VersionColumn: "version", DataColumns: []string{"note", "details"}}
var subject = states.Subject{ID: "w1", TenantID: "tenant-a"}

func paymentMachine(t *testing.T) *states.Machine[paymentState, paymentAction] {
	t.Helper()
	m, err := states.Compile(states.Definition[paymentState, paymentAction]{Name: "withdrawal.state", Revision: 1, Initial: "pending", States: []paymentState{"pending", "approved", "rejected"}, Terminal: []paymentState{"rejected"}, Aliases: map[paymentState]paymentState{"legacy_pending": "pending"}, Transitions: []states.Edge[paymentState, paymentAction]{{From: "pending", Action: "approve", To: "approved"}, {From: "pending", Action: "reject", To: "rejected"}, {From: "approved", Action: "reset", To: "pending"}, {From: "approved", Action: "resend", To: "approved"}}})
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func newRuntime(t *testing.T, store states.Store, opts states.RuntimeOptions) *states.Runtime[paymentState, paymentAction] {
	t.Helper()
	r, err := states.NewRuntime(paymentMachine(t), store, paymentBinding, opts)
	if err != nil {
		t.Fatal(err)
	}
	return r
}
func seed(t *testing.T) *memory.Store {
	t.Helper()
	s := memory.New()
	if err := s.Put(paymentBinding, subject, states.Record{State: "pending", Data: map[string]any{"note": "old", "details": map[string]any{"a": []string{"original"}}}}); err != nil {
		t.Fatal(err)
	}
	return s
}
func command(t *testing.T, r *states.Runtime[paymentState, paymentAction], action paymentAction, opts states.CommandOptions[paymentState, paymentAction, approveInput]) states.Command[paymentState, paymentAction, approveInput] {
	t.Helper()
	c, err := states.NewCommand(r.Machine(), action, opts)
	if err != nil {
		t.Fatal(err)
	}
	return c
}
func request(key string) states.Request[approveInput] {
	return states.Request[approveInput]{Subject: subject, ExpectedVersion: 0, IdempotencyKey: key, Actor: states.Actor{Type: "admin", ID: "reviewer"}, Input: approveInput{Note: "reviewed"}}
}
func read(t *testing.T, s *memory.Store) states.Record {
	t.Helper()
	record, err := s.Get(paymentBinding, subject)
	if err != nil {
		t.Fatal(err)
	}
	return record
}

func TestConcurrentDistinctKeysOneWinner(t *testing.T) {
	s := seed(t)
	var handlers, events atomic.Int32
	r := newRuntime(t, s, states.RuntimeOptions{History: true, Idempotency: true, Listener: func(context.Context, states.Event) error { events.Add(1); return nil }})
	c := command(t, r, "approve", states.CommandOptions[paymentState, paymentAction, approveInput]{Handler: func(context.Context, states.Work[paymentState, paymentAction, approveInput]) (states.Changes, error) {
		handlers.Add(1)
		return states.Changes{"note": "approved"}, nil
	}})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	var winners, conflicts atomic.Int32
	errs := make(chan error, 100)
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			res, err := states.Execute(ctx, r, c, request(fmt.Sprintf("request-%d", i)))
			switch {
			case err == nil:
				if res.Status != states.Committed {
					errs <- fmt.Errorf("not committed: %v", res)
				}
				winners.Add(1)
			case errors.Is(err, states.ErrVersionConflict):
				conflicts.Add(1)
			default:
				errs <- err
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	if winners.Load() != 1 || conflicts.Load() != 99 || handlers.Load() != 1 || events.Load() != 2 {
		t.Fatalf("winners=%d conflicts=%d handlers=%d events=%d", winners.Load(), conflicts.Load(), handlers.Load(), events.Load())
	}
	history, err := r.History(ctx, subject, states.Actor{}, states.HistoryQuery{})
	if err != nil || len(history) != 1 {
		t.Fatalf("history=%v err=%v", history, err)
	}
}

func TestConcurrentSameKeyReplaysAndConflict(t *testing.T) {
	s := seed(t)
	var handlers atomic.Int32
	r := newRuntime(t, s, states.RuntimeOptions{History: true, Idempotency: true})
	c := command(t, r, "approve", states.CommandOptions[paymentState, paymentAction, approveInput]{Handler: func(context.Context, states.Work[paymentState, paymentAction, approveInput]) (states.Changes, error) {
		handlers.Add(1)
		return nil, nil
	}})
	results := make(chan states.Result, 100)
	errs := make(chan error, 100)
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			result, err := states.Execute(context.Background(), r, c, request("same-key"))
			if err != nil {
				errs <- err
			} else {
				results <- result
			}
		}()
	}
	wg.Wait()
	close(results)
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	var firstID string
	fresh, replays := 0, 0
	for result := range results {
		if firstID == "" {
			firstID = result.TransitionID
		}
		if result.TransitionID != firstID {
			t.Error("different transition IDs")
		}
		if result.Replayed {
			replays++
		} else {
			fresh++
		}
	}
	if fresh != 1 || replays != 99 || handlers.Load() != 1 {
		t.Fatalf("fresh=%d replays=%d handlers=%d", fresh, replays, handlers.Load())
	}
	changed := request("same-key")
	changed.Input.Note = "different"
	_, err := states.Execute(context.Background(), r, c, changed)
	if !errors.Is(err, states.ErrIdempotencyConflict) {
		t.Fatalf("got %v", err)
	}
	result, err := r.GetReceipt(context.Background(), subject, states.Actor{}, "same-key")
	if err != nil || result.TransitionID != firstID || result.Status != states.Committed {
		t.Fatalf("receipt=%+v err=%v", result, err)
	}
}

func TestABARejectsOldVersionAndSelfTransition(t *testing.T) {
	s := seed(t)
	var events []states.Event
	r := newRuntime(t, s, states.RuntimeOptions{History: true, Listener: func(_ context.Context, e states.Event) error { events = append(events, e); return nil }})
	approve := command(t, r, "approve", states.CommandOptions[paymentState, paymentAction, approveInput]{})
	if _, err := states.Execute(context.Background(), r, approve, request("")); err != nil {
		t.Fatal(err)
	}
	resend := command(t, r, "resend", states.CommandOptions[paymentState, paymentAction, approveInput]{})
	req := request("")
	req.ExpectedVersion = 1
	self, err := states.Execute(context.Background(), r, resend, req)
	if err != nil || self.From != self.To || self.NewVersion != 2 {
		t.Fatalf("%+v %v", self, err)
	}
	if len(events) != 3 {
		t.Fatalf("self transition generated state-changed event: %d", len(events))
	}
	reset := command(t, r, "reset", states.CommandOptions[paymentState, paymentAction, approveInput]{})
	req.ExpectedVersion = 2
	if _, err = states.Execute(context.Background(), r, reset, req); err != nil {
		t.Fatal(err)
	}
	_, err = states.Execute(context.Background(), r, approve, request(""))
	if !errors.Is(err, states.ErrVersionConflict) {
		t.Fatalf("old version allowed after ABA: %v", err)
	}
}

func TestGuardsCheckIsAdvisoryAndOperationalFailure(t *testing.T) {
	s := seed(t)
	r := newRuntime(t, s, states.RuntimeOptions{})
	allowed := true
	c := command(t, r, "approve", states.CommandOptions[paymentState, paymentAction, approveInput]{Guards: []states.Guard[paymentState, paymentAction, approveInput]{func(context.Context, states.Work[paymentState, paymentAction, approveInput]) (states.Decision, error) {
		if allowed {
			return states.Allow(), nil
		}
		return states.Deny("verification_required"), nil
	}}})
	check, err := states.Check(context.Background(), r, c, request(""))
	if err != nil || !check.Allowed {
		t.Fatalf("%+v %v", check, err)
	}
	allowed = false
	check, err = states.Check(context.Background(), r, c, request(""))
	if err != nil || check.Allowed || check.Code != "verification_required" {
		t.Fatalf("%+v %v", check, err)
	}
	_, err = states.Execute(context.Background(), r, c, request(""))
	if !errors.Is(err, states.ErrGuardRejected) {
		t.Fatal(err)
	}
	operational := errors.New("database unavailable")
	broken := command(t, r, "approve", states.CommandOptions[paymentState, paymentAction, approveInput]{Guards: []states.Guard[paymentState, paymentAction, approveInput]{func(context.Context, states.Work[paymentState, paymentAction, approveInput]) (states.Decision, error) {
		return states.Decision{}, operational
	}}})
	_, err = states.Execute(context.Background(), r, broken, request(""))
	if !errors.Is(err, operational) || errors.Is(err, states.ErrGuardRejected) {
		t.Fatalf("operational error mislabeled: %v", err)
	}
	if got := read(t, s); got.State != "pending" || got.Version != 0 {
		t.Fatal(got)
	}
}

func TestAuthorizationProtectsReplayHistoryAndReceipts(t *testing.T) {
	s := seed(t)
	authorized := true
	r := newRuntime(t, s, states.RuntimeOptions{History: true, Idempotency: true, Authorize: func(context.Context, states.Tx, states.Access) error {
		if !authorized {
			return states.ErrUnauthorized
		}
		return nil
	}})
	c := command(t, r, "approve", states.CommandOptions[paymentState, paymentAction, approveInput]{})
	if _, err := states.Execute(context.Background(), r, c, request("key")); err != nil {
		t.Fatal(err)
	}
	authorized = false
	if _, err := states.Execute(context.Background(), r, c, request("key")); !errors.Is(err, states.ErrUnauthorized) {
		t.Fatalf("replay leaked: %v", err)
	}
	if _, err := r.GetReceipt(context.Background(), subject, states.Actor{}, "key"); !errors.Is(err, states.ErrUnauthorized) {
		t.Fatalf("receipt leaked: %v", err)
	}
	if _, err := r.History(context.Background(), subject, states.Actor{}, states.HistoryQuery{}); !errors.Is(err, states.ErrUnauthorized) {
		t.Fatalf("history leaked: %v", err)
	}
	authorized = true
	other := subject
	other.TenantID = "tenant-b"
	if err := s.Put(paymentBinding, other, states.Record{State: "pending"}); err != nil {
		t.Fatal(err)
	}
	if _, err := r.GetReceipt(context.Background(), other, states.Actor{}, "key"); !errors.Is(err, states.ErrNotFound) {
		t.Fatalf("cross-tenant receipt: %v", err)
	}
	history, err := r.History(context.Background(), other, states.Actor{}, states.HistoryQuery{})
	if err != nil || len(history) != 0 {
		t.Fatalf("cross-tenant history: %+v %v", history, err)
	}
}

func TestExternalCommitRollbackAndIgnoredFailure(t *testing.T) {
	for _, commit := range []bool{false, true} {
		t.Run(fmt.Sprintf("commit=%v", commit), func(t *testing.T) {
			s := seed(t)
			var events int
			r := newRuntime(t, s, states.RuntimeOptions{History: true, Listener: func(context.Context, states.Event) error { events++; return nil }})
			c := command(t, r, "approve", states.CommandOptions[paymentState, paymentAction, approveInput]{})
			tx, err := s.Begin(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback(context.Background())
			res, err := states.ExecuteInTransaction(context.Background(), r, tx, c, request(""))
			if err != nil || res.Status != states.Pending || events != 0 {
				t.Fatalf("before commit %+v %v events=%d", res, err, events)
			}
			if commit {
				err = tx.Commit(context.Background())
			} else {
				err = tx.Rollback(context.Background())
			}
			if err != nil {
				t.Fatal(err)
			}
			got := read(t, s)
			if commit {
				if got.State != "approved" || events != 2 {
					t.Fatalf("%+v events=%d", got, events)
				}
			} else if got.State != "pending" || events != 0 {
				t.Fatalf("%+v events=%d", got, events)
			}
		})
	}
	s := seed(t)
	base := newRuntime(t, s, states.RuntimeOptions{})
	failure := errors.New("handler failed")
	c := command(t, base, "approve", states.CommandOptions[paymentState, paymentAction, approveInput]{Handler: func(ctx context.Context, w states.Work[paymentState, paymentAction, approveInput]) (states.Changes, error) {
		if err := w.Tx.CompareAndSwap(ctx, paymentBinding, w.Subject, w.Record, "approved", nil); err != nil {
			return nil, err
		}
		return nil, failure
	}})
	tx, err := s.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.Background())
	_, err = states.ExecuteInTransaction(context.Background(), base, tx, c, request(""))
	if !errors.Is(err, failure) {
		t.Fatal(err)
	}
	// Intentionally ignore the command error and commit the outer transaction.
	if err = tx.Commit(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := read(t, s); got.State != "pending" || got.Version != 0 {
		t.Fatalf("partial command survived: %+v", got)
	}
}

type interceptStore struct {
	base states.Store
	wrap func(states.Transaction) states.Transaction
}

func (s interceptStore) Begin(ctx context.Context) (states.Transaction, error) {
	tx, err := s.base.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return s.wrap(tx), nil
}

type historyFailureTx struct {
	states.Transaction
	failure error
}

func (t *historyFailureTx) AppendHistory(context.Context, states.HistoryEntry) error {
	return t.failure
}

type unknownCommitTx struct {
	states.Transaction
	failure error
}

func (t *unknownCommitTx) Commit(ctx context.Context) error {
	if err := t.Transaction.Commit(ctx); err != nil {
		return err
	}
	return t.failure
}

func TestHistoryAndOutboxFailureRollback(t *testing.T) {
	for _, kind := range []string{"history", "outbox", "handler", "patch"} {
		t.Run(kind, func(t *testing.T) {
			s := seed(t)
			failure := errors.New(kind + " failed")
			var store states.Store = s
			opts := states.RuntimeOptions{History: true, Idempotency: true}
			if kind == "history" {
				store = interceptStore{base: s, wrap: func(tx states.Transaction) states.Transaction {
					return &historyFailureTx{Transaction: tx, failure: failure}
				}}
			}
			if kind == "outbox" {
				opts.EventSink = states.EventSinkFunc(func(context.Context, states.Tx, states.Event) error { return failure })
			}
			r := newRuntime(t, store, opts)
			c := command(t, r, "approve", states.CommandOptions[paymentState, paymentAction, approveInput]{Handler: func(ctx context.Context, w states.Work[paymentState, paymentAction, approveInput]) (states.Changes, error) {
				if kind == "handler" {
					return nil, failure
				}
				if kind == "patch" {
					return states.Changes{"version": 500}, nil
				}
				return states.Changes{"note": "new"}, nil
			}})
			_, err := states.Execute(context.Background(), r, c, request("key"))
			if kind == "patch" {
				if !errors.Is(err, states.ErrInvalidRequest) {
					t.Fatal(err)
				}
			} else if !errors.Is(err, failure) {
				t.Fatal(err)
			}
			if got := read(t, s); got.State != "pending" || got.Version != 0 || got.Data["note"] != "old" {
				t.Fatalf("not rolled back: %+v", got)
			}
			if _, err = r.GetReceipt(context.Background(), subject, states.Actor{}, "key"); !errors.Is(err, states.ErrNotFound) {
				t.Fatalf("receipt survived: %v", err)
			}
		})
	}
}

func TestUnknownCommitRecoversByReceipt(t *testing.T) {
	s := seed(t)
	failure := errors.New("connection lost after sending COMMIT")
	store := interceptStore{base: s, wrap: func(tx states.Transaction) states.Transaction {
		return &unknownCommitTx{Transaction: tx, failure: failure}
	}}
	r := newRuntime(t, store, states.RuntimeOptions{Idempotency: true})
	var calls int
	c := command(t, r, "approve", states.CommandOptions[paymentState, paymentAction, approveInput]{Handler: func(context.Context, states.Work[paymentState, paymentAction, approveInput]) (states.Changes, error) {
		calls++
		return nil, nil
	}})
	res, err := states.Execute(context.Background(), r, c, request("key"))
	if !errors.Is(err, states.ErrOutcomeUnknown) || !errors.Is(err, failure) || res.Status != states.OutcomeUnknown || res.TransitionID == "" {
		t.Fatalf("%+v %v", res, err)
	}
	recovered, err := r.GetReceipt(context.Background(), subject, states.Actor{}, "key")
	if err != nil || recovered.TransitionID != res.TransitionID || recovered.Status != states.Committed {
		t.Fatalf("%+v %v", recovered, err)
	}
	replayed, err := states.Execute(context.Background(), r, c, request("key"))
	if err != nil || !replayed.Replayed || calls != 1 {
		t.Fatalf("%+v %v calls=%d", replayed, err, calls)
	}
}

func TestListenerFailureDoesNotRepeatCommittedTransition(t *testing.T) {
	s := seed(t)
	listenerFailure := errors.New("notification offline")
	var handlers, listeners, diagnostics int
	r := newRuntime(t, s, states.RuntimeOptions{Idempotency: true, Listener: func(context.Context, states.Event) error { listeners++; return listenerFailure }, ListenerError: func(context.Context, states.Event, error) { diagnostics++ }})
	c := command(t, r, "approve", states.CommandOptions[paymentState, paymentAction, approveInput]{Handler: func(context.Context, states.Work[paymentState, paymentAction, approveInput]) (states.Changes, error) {
		handlers++
		return nil, nil
	}})
	res, err := states.Execute(context.Background(), r, c, request("key"))
	if err != nil || res.Status != states.Committed || !errors.Is(res.AfterCommitError, listenerFailure) {
		t.Fatalf("%+v %v", res, err)
	}
	res, err = states.Execute(context.Background(), r, c, request("key"))
	if err != nil || !res.Replayed || handlers != 1 || listeners != 2 || diagnostics != 2 {
		t.Fatalf("%+v %v counts %d/%d/%d", res, err, handlers, listeners, diagnostics)
	}
}

func TestInputSnapshotAndMetadataIsolation(t *testing.T) {
	s := seed(t)
	var seen []states.Event
	r := newRuntime(t, s, states.RuntimeOptions{History: true, MetadataKeys: []string{"safe"}, Listener: func(_ context.Context, e states.Event) error {
		seen = append(seen, e)
		e.Entry.Metadata["safe"] = "changed"
		return nil
	}})
	c := command(t, r, "approve", states.CommandOptions[paymentState, paymentAction, approveInput]{Guards: []states.Guard[paymentState, paymentAction, approveInput]{func(_ context.Context, w states.Work[paymentState, paymentAction, approveInput]) (states.Decision, error) {
		w.Input.Tags["x"][0] = "guard"
		w.Record.Data["note"] = "guard"
		return states.Allow(), nil
	}}, Handler: func(_ context.Context, w states.Work[paymentState, paymentAction, approveInput]) (states.Changes, error) {
		if w.Input.Tags["x"][0] != "original" || w.Record.Data["note"] != "old" {
			return nil, errors.New("guard mutated handler view")
		}
		w.Input.Tags["x"][0] = "handler"
		w.Record.Data["details"].(map[string]any)["a"].([]string)[0] = "changed"
		return nil, nil
	}})
	req := request("")
	req.Input.Tags = map[string][]string{"x": {"original"}}
	req.Metadata = map[string]string{"safe": "value", "password": "secret"}
	if _, err := states.Execute(context.Background(), r, c, req); err != nil {
		t.Fatal(err)
	}
	if req.Input.Tags["x"][0] != "original" || req.Metadata["safe"] != "value" {
		t.Fatal("caller mutated")
	}
	if read(t, s).Data["details"].(map[string]any)["a"].([]string)[0] != "original" {
		t.Fatal("snapshot leaked into store")
	}
	history, err := r.History(context.Background(), subject, states.Actor{}, states.HistoryQuery{})
	if err != nil || len(history) != 1 || history[0].Metadata["safe"] != "value" || history[0].Metadata["password"] != "" {
		t.Fatalf("history=%+v %v", history, err)
	}
	if len(seen) != 2 {
		t.Fatalf("events=%d", len(seen))
	}
}

func TestUnknownAndLegacyStoredStates(t *testing.T) {
	for _, stored := range []string{"unknown", "", "legacy_pending"} {
		t.Run(stored, func(t *testing.T) {
			s := seed(t)
			if err := s.Put(paymentBinding, subject, states.Record{State: stored}); err != nil {
				t.Fatal(err)
			}
			r := newRuntime(t, s, states.RuntimeOptions{})
			c := command(t, r, "approve", states.CommandOptions[paymentState, paymentAction, approveInput]{})
			res, err := states.Execute(context.Background(), r, c, request(""))
			if stored == "legacy_pending" {
				if err != nil || res.From != stored || res.To != "approved" {
					t.Fatalf("%+v %v", res, err)
				}
			} else if !errors.Is(err, states.ErrUnknownState) {
				t.Fatalf("unknown state defaulted: %v", err)
			}
		})
	}
}

func TestMultipleFieldsShareRowVersion(t *testing.T) {
	s := seed(t)
	fulfillment := paymentBinding
	fulfillment.StateColumn = "fulfillment_state"
	if err := s.Put(fulfillment, subject, states.Record{State: "pending"}); err != nil {
		t.Fatal(err)
	}
	payment := newRuntime(t, s, states.RuntimeOptions{})
	other, err := states.NewRuntime(payment.Machine(), s, fulfillment, states.RuntimeOptions{})
	if err != nil {
		t.Fatal(err)
	}
	c := command(t, payment, "approve", states.CommandOptions[paymentState, paymentAction, approveInput]{})
	tx, err := s.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.Background())
	if _, err = states.ExecuteInTransaction(context.Background(), payment, tx, c, request("")); err != nil {
		t.Fatal(err)
	}
	if _, err = states.ExecuteInTransaction(context.Background(), other, tx, c, request("")); !errors.Is(err, states.ErrVersionConflict) {
		t.Fatalf("stale second field accepted: %v", err)
	}
	req := request("")
	req.ExpectedVersion = 1
	if _, err = states.ExecuteInTransaction(context.Background(), other, tx, c, req); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(context.Background()); err != nil {
		t.Fatal(err)
	}
	one := read(t, s)
	two, err := s.Get(fulfillment, subject)
	if err != nil || one.Version != 2 || two.Version != 2 || one.State != "approved" || two.State != "approved" {
		t.Fatalf("%+v %+v %v", one, two, err)
	}
}

func TestBindingRejectsUntrustedColumnsAndRecordCloneCycles(t *testing.T) {
	for _, change := range []func(*states.Binding){func(b *states.Binding) { b.Table = "withdrawals; DROP TABLE users" }, func(b *states.Binding) { b.DataColumns = []string{"version"} }, func(b *states.Binding) { b.TenantColumn = "state" }} {
		b := paymentBinding
		change(&b)
		if err := b.Validate(); !errors.Is(err, states.ErrInvalidBinding) {
			t.Fatalf("binding accepted: %+v %v", b, err)
		}
	}
	cyclic := []any{nil}
	cyclic[0] = cyclic
	record := states.Record{Data: map[string]any{"slice": cyclic}}
	record.Data["self"] = record.Data
	clone := record.Clone()
	clone.Data["new"] = true
	if _, exists := record.Data["new"]; exists {
		t.Fatal("clone shares map")
	}
	if clone.Data["self"].(map[string]any)["new"] != true {
		t.Fatal("cycle not preserved")
	}
}

func TestRuntimeRejectsZeroMachineAndTypedNilStore(t *testing.T) {
	var nilStore *memory.Store
	if _, err := states.NewRuntime(paymentMachine(t), nilStore, paymentBinding, states.RuntimeOptions{}); !errors.Is(err, states.ErrInvalidDefinition) {
		t.Fatalf("typed nil store: %v", err)
	}
	if _, err := states.NewRuntime(&states.Machine[paymentState, paymentAction]{}, memory.New(), paymentBinding, states.RuntimeOptions{}); !errors.Is(err, states.ErrInvalidDefinition) {
		t.Fatalf("zero machine: %v", err)
	}
}

func TestExternalOperationCancellationRollsBackAndPreservesOuter(t *testing.T) {
	s := seed(t)
	r := newRuntime(t, s, states.RuntimeOptions{History: true})
	operation, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := command(t, r, "approve", states.CommandOptions[paymentState, paymentAction, approveInput]{Handler: func(ctx context.Context, w states.Work[paymentState, paymentAction, approveInput]) (states.Changes, error) {
		cancel()
		if ctx.Err() == nil {
			return nil, errors.New("handler lost operation cancellation")
		}
		return states.Changes{"note": "must not persist"}, nil
	}})
	tx, err := s.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.Background())
	if _, err = states.ExecuteInTransaction(operation, r, tx, c, request("")); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled operation: %v", err)
	}
	valid := command(t, r, "approve", states.CommandOptions[paymentState, paymentAction, approveInput]{})
	if _, err = states.ExecuteInTransaction(context.Background(), r, tx, valid, request("")); err != nil {
		t.Fatalf("outer transaction unusable: %v", err)
	}
	if err = tx.Commit(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := read(t, s); got.State != "approved" || got.Data["note"] != "old" {
		t.Fatalf("canceled effect survived: %+v", got)
	}
}

func TestBindingsCannotReplayAcrossTables(t *testing.T) {
	s := seed(t)
	second := paymentBinding
	second.Table = "archived_withdrawals"
	if err := s.Put(second, subject, states.Record{State: "pending"}); err != nil {
		t.Fatal(err)
	}
	r := newRuntime(t, s, states.RuntimeOptions{History: true, Idempotency: true})
	other, err := states.NewRuntime(r.Machine(), s, second, states.RuntimeOptions{History: true, Idempotency: true})
	if err != nil {
		t.Fatal(err)
	}
	c := command(t, r, "approve", states.CommandOptions[paymentState, paymentAction, approveInput]{})
	one, err := states.Execute(context.Background(), r, c, request("key"))
	if err != nil {
		t.Fatal(err)
	}
	two, err := states.Execute(context.Background(), other, c, request("key"))
	if err != nil || two.Replayed || two.TransitionID == one.TransitionID || two.BindingID == one.BindingID {
		t.Fatalf("cross-binding replay: %+v %v", two, err)
	}
	for _, runtime := range []*states.Runtime[paymentState, paymentAction]{r, other} {
		history, err := runtime.History(context.Background(), subject, states.Actor{}, states.HistoryQuery{})
		if err != nil || len(history) != 1 || history[0].Result.BindingID != runtime.Binding().Identity() {
			t.Fatalf("cross-binding history: %+v %v", history, err)
		}
	}
}

func TestDynamicInputKeepsLargeIntegersDistinct(t *testing.T) {
	s := seed(t)
	r := newRuntime(t, s, states.RuntimeOptions{Idempotency: true})
	var observed string
	c, err := states.NewCommand(r.Machine(), paymentAction("approve"), states.CommandOptions[paymentState, paymentAction, map[string]any]{Handler: func(_ context.Context, w states.Work[paymentState, paymentAction, map[string]any]) (states.Changes, error) {
		observed = w.Input["amount"].(json.Number).String()
		return nil, nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	req := states.Request[map[string]any]{Subject: subject, ExpectedVersion: 0, IdempotencyKey: "precise", Input: map[string]any{"amount": int64(9007199254740993)}}
	if _, err = states.Execute(context.Background(), r, c, req); err != nil {
		t.Fatal(err)
	}
	if observed != "9007199254740993" {
		t.Fatalf("rounded input: %s", observed)
	}
	req.Input["amount"] = int64(9007199254740992)
	if _, err = states.Execute(context.Background(), r, c, req); !errors.Is(err, states.ErrIdempotencyConflict) {
		t.Fatalf("distinct integer falsely replayed: %v", err)
	}
}

func TestInvalidUTF8CannotCollapseFingerprintIdentity(t *testing.T) {
	s := seed(t)
	r := newRuntime(t, s, states.RuntimeOptions{Idempotency: true, MetadataKeys: []string{"safe"}})
	c := command(t, r, "approve", states.CommandOptions[paymentState, paymentAction, approveInput]{})
	for _, mutate := range []func(*states.Request[approveInput]){
		func(r *states.Request[approveInput]) { r.Input.Note = string([]byte{0xff}) },
		func(r *states.Request[approveInput]) { r.Actor.ID = string([]byte{0xff}) },
		func(r *states.Request[approveInput]) { r.Actor.Type = string([]byte{0xff}) },
		func(r *states.Request[approveInput]) { r.Reason = string([]byte{0xff}) },
		func(r *states.Request[approveInput]) { r.CorrelationID = string([]byte{0xff}) },
		func(r *states.Request[approveInput]) { r.Metadata = map[string]string{"safe": string([]byte{0xff})} },
	} {
		req := request("invalid")
		mutate(&req)
		if _, err := states.Execute(context.Background(), r, c, req); !errors.Is(err, states.ErrInvalidRequest) {
			t.Fatalf("invalid UTF8 accepted: %v", err)
		}
	}
}
