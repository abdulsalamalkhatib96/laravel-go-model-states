package laravel

import (
	"context"
	"errors"
	"testing"

	states "github.com/abdulsalamalkhatib96/laravel-go-model-states"
	framework "go.laravel.com"
	"go.laravel.com/db"
	"go.laravel.com/db/sqlite"
	"go.laravel.com/laraveltest"
)

func TestPackageRegistrationMigrationsAndCommands(t *testing.T) {
	m := testMachine(t)
	r := testRuntime(t, m, states.RuntimeOptions{History: true, Idempotency: true, Authorize: func(_ context.Context, _ states.Tx, a states.Access) error {
		if a.Actor.ID != "7" {
			return states.ErrUnauthorized
		}
		return nil
	}})
	p, err := New(Options{Machines: []Registration{{Runtime: r, Actor: func(context.Context) (states.Actor, error) { return request().Actor, nil }}}, Migrations: true})
	if err != nil {
		t.Fatal(err)
	}
	client := laraveltest.New(t, framework.Options{Packages: []framework.Package{p}, Drivers: []db.Driver{sqlite.Driver}}, laraveltest.Env(map[string]string{"DATABASE_URL": "sqlite::memory:"}))
	if From(client.Context()) != p {
		t.Fatal("package service not registered")
	}
	client.Command("migrate --force").AssertSuccessful()
	ctx := client.Context()
	for _, query := range []string{
		"CREATE TABLE orders (id TEXT NOT NULL, tenant_id TEXT NOT NULL, state TEXT NOT NULL, version INTEGER NOT NULL, note TEXT, deleted_at TEXT, PRIMARY KEY (tenant_id,id))",
		"INSERT INTO orders VALUES ('1','a','draft',0,'initial',NULL)",
	} {
		if _, err := db.Exec(ctx, query); err != nil {
			t.Fatal(err)
		}
	}
	client.Command("states:list").AssertSuccessful().AssertOutputContains("order.state")
	client.Command("states:inspect order.state").AssertSuccessful().AssertOutputContains("approved")
	client.Command("states:graph order.state").AssertSuccessful().AssertOutputContains("flowchart")
	client.Command("states:doctor").AssertSuccessful().AssertOutputContains("columns available")
	command, _ := states.NewCommand(m, "approve", states.CommandOptions[string, string, string]{})
	if _, err := states.Execute(ctx, r, command, request()); err != nil {
		t.Fatal(err)
	}
	client.Command("states:history order.state 1 --tenant=a --limit=10").AssertSuccessful().AssertOutputContains("approve")
	names := p.Names()
	names[0] = "mutated"
	if p.Names()[0] != "order.state" {
		t.Fatal("mutable registry")
	}
}

func TestPackageRejectsDuplicateAndNilRuntime(t *testing.T) {
	m := testMachine(t)
	r := testRuntime(t, m, states.RuntimeOptions{})
	if _, err := New(Options{Machines: []Registration{{Runtime: r}, {Runtime: r}}}); !errors.Is(err, states.ErrInvalidDefinition) {
		t.Fatal(err)
	}
	var absent *states.Runtime[string, string]
	if _, err := New(Options{Machines: []Registration{{Runtime: absent}}}); !errors.Is(err, states.ErrInvalidDefinition) {
		t.Fatal(err)
	}
}

func TestNativeTypedEventsWaitForOuterCommit(t *testing.T) {
	m := testMachine(t)
	committed, changed := 0, 0
	r := testRuntime(t, m, states.RuntimeOptions{History: true, Idempotency: true, Listener: Dispatch})
	client := laraveltest.New(t, framework.Options{Drivers: []db.Driver{sqlite.Driver}, Listeners: []framework.Listener{
		framework.Listen(func(context.Context, TransitionCommitted) error { committed++; return nil }),
		framework.Listen(func(context.Context, StateChanged) error { changed++; return nil }),
	}}, laraveltest.Env(map[string]string{"DATABASE_URL": "sqlite::memory:"}))
	ctx := client.Context()
	for _, query := range []string{
		"CREATE TABLE orders (id TEXT NOT NULL, tenant_id TEXT NOT NULL, state TEXT NOT NULL, version INTEGER NOT NULL, note TEXT, deleted_at TEXT, PRIMARY KEY (tenant_id,id))",
		"INSERT INTO orders VALUES ('1','a','draft',0,'initial',NULL)",
	} {
		if _, err := db.Exec(ctx, query); err != nil {
			t.Fatal(err)
		}
	}
	p, err := New(Options{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := (db.Migrator{DB: db.From(ctx), Migrations: p.Migrations()}).Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	command, _ := states.NewCommand(m, "approve", states.CommandOptions[string, string, string]{})
	if err := db.Transaction(ctx, func(txCtx context.Context) error {
		joined, err := NewStore(p.store.config).Join(txCtx)
		if err != nil {
			return err
		}
		result, err := states.ExecuteInTransaction(txCtx, r, joined, command, request())
		if err != nil {
			return err
		}
		if result.Status != states.Pending || committed != 0 || changed != 0 {
			t.Fatalf("premature event: %+v %d %d", result, committed, changed)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if committed != 1 || changed != 1 {
		t.Fatalf("event counts %d %d", committed, changed)
	}
}
