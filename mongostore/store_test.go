package mongostore

import (
	"context"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	states "github.com/abdulsalamalkhatib96/laravel-go-model-states"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func fixture(t *testing.T) (*Store, context.Context, states.Binding, states.Subject) {
	t.Helper()
	uri := os.Getenv("MODEL_STATES_MONGO_URI")
	if uri == "" {
		if os.Getenv("MODEL_STATES_REQUIRE_MONGO") == "1" {
			t.Fatal("MongoDB replica-set URI required")
		}
		t.Skip("MongoDB replica set not configured")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	client, err := mongo.Connect(options.Client().ApplyURI(uri).SetTimeout(10 * time.Second))
	if err != nil {
		t.Fatal(err)
	}
	db := client.Database("model_states_test_" + bson.NewObjectID().Hex())
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 15*time.Second)
		defer stop()
		if err := db.Drop(cleanup); err != nil {
			t.Error(err)
		}
		if err := client.Disconnect(cleanup); err != nil {
			t.Error(err)
		}
	})
	store, err := New(db, Config{ObjectID: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	binding := states.Binding{SubjectType: "order", Table: "orders", IDColumn: "_id", TenantColumn: "tenant", StateColumn: "state", VersionColumn: "version", DeletedAtColumn: "deleted_at", DataColumns: []string{"note"}}
	id := bson.NewObjectID()
	subject := states.Subject{ID: id.Hex(), TenantID: "tenant-a"}
	_, err = db.Collection(binding.Table).InsertOne(ctx, bson.D{{Key: "_id", Value: id}, {Key: "tenant", Value: subject.TenantID}, {Key: "state", Value: "draft"}, {Key: "version", Value: int64(0)}, {Key: "note", Value: "old"}})
	if err != nil {
		t.Fatal(err)
	}
	// Pre-create the related collection; handlers write in the same session.
	if err := db.CreateCollection(ctx, "ledger"); err != nil {
		t.Fatal(err)
	}
	return store, ctx, binding, subject
}

func machine(t *testing.T) *states.Machine[string, string] {
	t.Helper()
	m, err := states.Compile(states.Definition[string, string]{Name: "order.state", Revision: 1, Initial: "draft", States: []string{"draft", "approved"}, Terminal: []string{"approved"}, Transitions: []states.Edge[string, string]{{From: "draft", Action: "approve", To: "approved"}}})
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func TestTransactionalRollbackReplayHistoryAndOutbox(t *testing.T) {
	store, ctx, binding, subject := fixture(t)
	m := machine(t)
	var notifications atomic.Int32
	r, err := states.NewRuntime(m, store, binding, states.RuntimeOptions{
		History:     true,
		Idempotency: true,
		EventSink:   OutboxSink{Store: store},
		Authorize: func(_ context.Context, _ states.Tx, access states.Access) error {
			if access.Actor.ID != "admin" {
				return states.ErrUnauthorized
			}
			return nil
		},
		Listener: func(context.Context, states.Event) error { notifications.Add(1); return nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	failure := errors.New("rollback probe")
	var handlers atomic.Int32
	command, err := states.NewCommand(m, "approve", states.CommandOptions[string, string, bool]{Handler: func(ctx context.Context, work states.Work[string, string, bool]) (states.Changes, error) {
		handlers.Add(1)
		db, err := Database(work.Tx)
		if err != nil {
			return nil, err
		}
		if _, err := db.Collection("ledger").InsertOne(ctx, bson.D{{Key: "_id", Value: "related-write"}}); err != nil {
			return nil, err
		}
		if work.Input {
			return nil, failure
		}
		return states.Changes{"note": "approved"}, nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	req := states.Request[bool]{Subject: subject, ExpectedVersion: 0, IdempotencyKey: "approve-1", Actor: states.Actor{ID: "admin"}}
	req.Input = true
	if _, err := states.Execute(ctx, r, command, req); !errors.Is(err, failure) {
		t.Fatalf("expected rollback: %v", err)
	}
	if count, err := store.db.Collection("ledger").CountDocuments(ctx, bson.D{}); err != nil || count != 0 {
		t.Fatalf("related write leaked: %d %v", count, err)
	}
	req.Input = false
	wrong := req
	wrong.Subject.TenantID = "tenant-b"
	if _, err := states.Execute(ctx, r, command, wrong); !errors.Is(err, states.ErrNotFound) {
		t.Fatalf("cross-tenant access: %v", err)
	}
	result, err := states.Execute(ctx, r, command, req)
	if err != nil || result.Status != states.Committed || result.NewVersion != 1 || result.Replayed {
		t.Fatalf("execute: %+v %v", result, err)
	}
	replay, err := states.Execute(ctx, r, command, req)
	if err != nil || !replay.Replayed || replay.TransitionID != result.TransitionID || handlers.Load() != 2 {
		t.Fatalf("replay: %+v %v calls=%d", replay, err, handlers.Load())
	}
	denied := req
	denied.Actor.ID = "other"
	if _, err := states.Execute(ctx, r, command, denied); !errors.Is(err, states.ErrUnauthorized) {
		t.Fatalf("unauthorized replay: %v", err)
	}
	history, err := r.History(ctx, subject, req.Actor, states.HistoryQuery{})
	if err != nil || len(history) != 1 || history[0].Result.TransitionID != result.TransitionID || notifications.Load() != 2 {
		t.Fatalf("history/events: %+v %v", history, err)
	}
	if events, err := store.PendingEvents(ctx, 10); err != nil || len(events) != 2 {
		t.Fatalf("outbox: %d %v", len(events), err)
	}
	if n, err := store.PublishPending(ctx, 10, func(context.Context, states.Event) error { return failure }); n != 0 || !errors.Is(err, failure) {
		t.Fatalf("failure: %d %v", n, err)
	}
	if n, err := store.PublishPending(ctx, 10, func(context.Context, states.Event) error { return nil }); n != 2 || err != nil {
		t.Fatalf("publish: %d %v", n, err)
	}
	if events, err := store.PendingEvents(ctx, 10); err != nil || len(events) != 0 {
		t.Fatalf("pending: %d %v", len(events), err)
	}
	tx, err := store.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	called := false
	if err := tx.Atomic(tx.Context(), func(states.Tx) error { called = true; return nil }); !errors.Is(err, states.ErrUnsupportedCapability) || called {
		t.Fatalf("savepoint silently allowed: %v", err)
	}
	if _, err := tx.Load(ctx, binding, subject, false); !errors.Is(err, states.ErrInvalidRequest) {
		t.Fatalf("outside session accepted: %v", err)
	}
}

func TestConcurrentMongoTransactionsOnlyOneCommittedTransition(t *testing.T) {
	store, ctx, binding, subject := fixture(t)
	m := machine(t)
	r, err := states.NewRuntime(m, store, binding, states.RuntimeOptions{History: true, Idempotency: true})
	if err != nil {
		t.Fatal(err)
	}
	cmd, err := states.NewCommand(m, "approve", states.CommandOptions[string, string, string]{})
	if err != nil {
		t.Fatal(err)
	}
	req := states.Request[string]{Subject: subject, IdempotencyKey: "same", Input: "approved"}
	var wg sync.WaitGroup
	var committed atomic.Int32
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := states.Execute(ctx, r, cmd, req)
			if err == nil && !res.Replayed {
				committed.Add(1)
			} else if err != nil && !errors.Is(err, states.ErrTransactionDoomed) && !errors.Is(err, states.ErrVersionConflict) && !errors.Is(err, states.ErrOutcomeUnknown) && !errors.Is(err, states.ErrIdempotencyConflict) {
				t.Errorf("unexpected conflict: %v", err)
			}
		}()
	}
	wg.Wait()
	if committed.Load() != 1 {
		t.Fatalf("committed count: %d", committed.Load())
	}
	replay, err := states.Execute(ctx, r, cmd, req)
	if err != nil || !replay.Replayed {
		t.Fatalf("outcome recovery: %+v %v", replay, err)
	}
	history, err := r.History(ctx, subject, states.Actor{}, states.HistoryQuery{})
	if err != nil || len(history) != 1 {
		t.Fatalf("history: %d %v", len(history), err)
	}
}
