package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"

	states "github.com/abdulsalamalkhatib96/laravel-go-model-states"
	"github.com/abdulsalamalkhatib96/laravel-go-model-states/sqlstore"
	_ "github.com/mattn/go-sqlite3"
)

func run() error {
	ctx := context.Background()
	dir, err := os.MkdirTemp("", "model-states-outbox-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	db, err := sql.Open("sqlite3", "file:"+filepath.Join(dir, "example.db")+"?_busy_timeout=30000")
	if err != nil {
		return err
	}
	defer db.Close()
	if _, err = db.ExecContext(ctx, `CREATE TABLE orders (id TEXT NOT NULL, tenant_id TEXT NOT NULL, state TEXT NOT NULL, version INTEGER NOT NULL, PRIMARY KEY(tenant_id,id)); INSERT INTO orders VALUES ('42','shop','draft',0)`); err != nil {
		return err
	}
	config := sqlstore.Config{Dialect: sqlstore.SQLite}
	store, err := sqlstore.New(db, config)
	if err != nil {
		return err
	}
	if err = store.Migrate(ctx); err != nil {
		return err
	}
	machine, err := states.Compile(states.Definition[string, string]{Name: "order.state", Revision: 1, Initial: "draft", States: []string{"draft", "confirmed"}, Terminal: []string{"confirmed"}, Transitions: []states.Edge[string, string]{{From: "draft", Action: "confirm", To: "confirmed"}}})
	if err != nil {
		return err
	}
	runtime, err := states.NewRuntime(machine, store, states.Binding{SubjectType: "order", Table: "orders", IDColumn: "id", TenantColumn: "tenant_id", StateColumn: "state", VersionColumn: "version"}, states.RuntimeOptions{History: true, Idempotency: true, EventSink: sqlstore.OutboxSink{Config: config}})
	if err != nil {
		return err
	}
	handlers := 0
	command, err := states.NewCommand(machine, "confirm", states.CommandOptions[string, string, struct{}]{Handler: func(context.Context, states.Work[string, string, struct{}]) (states.Changes, error) {
		handlers++
		return nil, nil
	}})
	if err != nil {
		return err
	}
	request := states.Request[struct{}]{Subject: states.Subject{ID: "42", TenantID: "shop"}, ExpectedVersion: 0, IdempotencyKey: "checkout-42"}
	result, err := states.Execute(ctx, runtime, command, request)
	if err != nil {
		return err
	}
	fmt.Printf("transition %s; handler calls: %d\n", result.Status, handlers)
	offline := errors.New("broker temporarily offline")
	sent, err := store.PublishPending(ctx, 100, func(context.Context, states.Event) error { return offline })
	if !errors.Is(err, offline) {
		return fmt.Errorf("expected delivery failure, got %v", err)
	}
	fmt.Printf("first batch acknowledged: %d; events remain durable\n", sent)
	seen := map[string]bool{}
	sent, err = store.PublishPending(ctx, 100, func(_ context.Context, e states.Event) error {
		if !seen[e.ID] {
			fmt.Printf("consume %s v%d\n", e.Type, e.Entry.Result.NewVersion)
			seen[e.ID] = true
		}
		return nil
	})
	if err != nil {
		return err
	}
	// A retry of the original request returns its receipt, without new events.
	replay, err := states.Execute(ctx, runtime, command, request)
	if err != nil {
		return err
	}
	pending, err := store.PendingEvents(ctx, 100)
	if err != nil {
		return err
	}
	fmt.Printf("delivered: %d; pending: %d; replayed: %t; handler calls: %d\n", sent, len(pending), replay.Replayed, handlers)
	return nil
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}
