// Run with: cd laravel && go run ./examples/orders
// This example boots a real Laravel application with an isolated in-memory
// SQLite database. It creates no external resources and needs no .env file.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"strings"

	states "github.com/abdulsalamalkhatib96/laravel-go-model-states"
	statelaravel "github.com/abdulsalamalkhatib96/laravel-go-model-states/laravel"
	"github.com/abdulsalamalkhatib96/laravel-go-model-states/sqlstore"
	framework "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/crypt"
	"go.laravel.com/db"
	"go.laravel.com/db/sqlite"
	"go.laravel.com/model"
)

type OrderState string
type OrderAction string

const (
	Draft    OrderState  = "draft"
	Approved OrderState  = "approved"
	Approve  OrderAction = "approve"
)

// Named string states work directly with Laravel's model serialization.
type Order struct {
	ID       string     `json:"id"`
	TenantID string     `json:"tenant_id"`
	State    OrderState `json:"state"`
	Version  int64      `json:"version"`
	Note     string     `json:"note"`
}

type ApproveInput struct {
	Note string `json:"note"`
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	machine, err := states.Compile(states.Definition[OrderState, OrderAction]{Name: "order.state", Revision: 1, Initial: Draft, States: []OrderState{Draft, Approved}, Terminal: []OrderState{Approved}, Transitions: []states.Edge[OrderState, OrderAction]{{From: Draft, Action: Approve, To: Approved}}})
	if err != nil {
		return err
	}
	binding := states.Binding{SubjectType: "order", Table: "orders", IDColumn: "id", TenantColumn: "tenant_id", StateColumn: "state", VersionColumn: "version", DataColumns: []string{"note"}}
	bound, err := statelaravel.BindModel(machine, binding)
	if err != nil {
		return err
	}
	store := statelaravel.NewStore(sqlstore.Config{})
	runtime, err := states.NewRuntime(machine, store, binding, states.RuntimeOptions{History: true, Idempotency: true, Listener: statelaravel.Dispatch, Authorize: func(_ context.Context, _ states.Tx, access states.Access) error {
		// Production applications resolve this actor from their auth context.
		if access.Actor != (states.Actor{Type: "system", ID: "demo"}) {
			return states.ErrUnauthorized
		}
		return nil
	}})
	if err != nil {
		return err
	}
	approve, err := states.NewCommand(machine, Approve, states.CommandOptions[OrderState, OrderAction, ApproveInput]{
		Guards: []states.Guard[OrderState, OrderAction, ApproveInput]{func(_ context.Context, work states.Work[OrderState, OrderAction, ApproveInput]) (states.Decision, error) {
			if strings.TrimSpace(work.Input.Note) == "" {
				return states.Deny("note_required"), nil
			}
			return states.Allow(), nil
		}},
		Handler: func(ctx context.Context, work states.Work[OrderState, OrderAction, ApproveInput]) (states.Changes, error) {
			// Native db helpers join exactly the transaction used by the executor.
			_, err := db.Exec(ctx, "INSERT INTO order_notes (order_id, body) VALUES (?, ?)", work.Subject.ID, work.Input.Note)
			return states.Changes{"note": work.Input.Note}, err
		},
	})
	if err != nil {
		return err
	}
	pkg, err := statelaravel.New(statelaravel.Options{Machines: []statelaravel.Registration{{Runtime: runtime}}, Migrations: true})
	if err != nil {
		return err
	}
	app, err := framework.New(framework.Options{
		// Explicit local settings keep this demonstration independent of the
		// host's database and any surrounding application's .env file.
		Env:      config.NewEnv(map[string]string{"APP_ENV": "local", "APP_KEY": crypt.GenerateKey(crypt.AES256CBC), "DATABASE_URL": "sqlite::memory:", "SESSION_DRIVER": "memory", "CACHE_STORE": "memory", "QUEUE_CONNECTION": "sync", "FEATURE_STORE": "memory", "WORKFLOW_STORE": "memory", "BROADCAST_CONNECTION": "discard", "OTEL_SDK_DISABLED": "true"}),
		Drivers:  []db.Driver{sqlite.Driver},
		Packages: []framework.Package{pkg},
	})
	if err != nil {
		return err
	}
	defer app.Close()
	ctx := app.Context(context.Background())
	if statelaravel.From(ctx) != pkg {
		return fmt.Errorf("package service not registered")
	}
	migrations := append(pkg.Migrations(), db.Migration{Name: "2026_12_08_000002_create_example_orders", Run: func(ctx context.Context) error {
		for _, sql := range []string{"CREATE TABLE orders (id TEXT PRIMARY KEY, tenant_id TEXT NOT NULL, state TEXT NOT NULL, version INTEGER NOT NULL, note TEXT NOT NULL)", "CREATE TABLE order_notes (order_id TEXT NOT NULL, body TEXT NOT NULL)"} {
			if _, err := db.Exec(ctx, sql); err != nil {
				return err
			}
		}
		return nil
	}})
	if _, err := (db.Migrator{DB: db.From(ctx), Migrations: migrations}).Migrate(ctx); err != nil {
		return err
	}
	order := Order{ID: "order-1", TenantID: "demo-brand"}
	if err := bound.InitializeNew(&order.State); err != nil {
		return err
	}
	if err := model.Create(ctx, &order); err != nil {
		return err
	}
	request := states.Request[ApproveInput]{Subject: states.Subject{ID: order.ID, TenantID: order.TenantID}, Actor: states.Actor{Type: "system", ID: "demo"}, ExpectedVersion: order.Version, IdempotencyKey: "approval-1", Input: ApproveInput{Note: "Review completed"}}
	var pending states.Result
	if err := db.Transaction(ctx, func(txCtx context.Context) error {
		joined, err := store.Join(txCtx)
		if err != nil {
			return err
		}
		pending, err = states.ExecuteInTransaction(txCtx, runtime, joined, approve, request)
		if err != nil {
			return err
		}
		if pending.Status != states.Pending {
			return fmt.Errorf("expected a pending result")
		}
		return nil
	}); err != nil {
		return err
	}
	receipt, err := runtime.GetReceipt(ctx, request.Subject, request.Actor, request.IdempotencyKey)
	if err != nil {
		return err
	}
	replay, err := states.Execute(ctx, runtime, approve, request)
	if err != nil {
		return err
	}
	query, err := bound.WhereStates(order.TenantID, Approved)
	if err != nil {
		return err
	}
	orders, err := query.Get[Order](ctx)
	if err != nil {
		return err
	}
	output := struct {
		PendingStatus states.CommitStatus `json:"pending_status"`
		Receipt       states.Result       `json:"receipt"`
		Replayed      bool                `json:"replayed"`
		Orders        []Order             `json:"orders"`
	}{pending.Status, receipt, replay.Replayed, orders}
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	return encoder.Encode(output)
}
