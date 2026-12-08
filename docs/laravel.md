# Laravel Go integration

The native adapter is a separate Go module so applications using the core state
machine do not inherit the framework's dependencies or toolchain requirement.
It is compiled against **`go.laravel.com v0.2.0`**, using **Go 1.27.4**. Laravel's
0.x APIs may change; other framework versions are not implicitly certified.

```bash
go get github.com/abdulsalamalkhatib96/laravel-go-model-states/laravel@v1.0.0
```

The module's import alias used below is `statelaravel`; its declared package
name is `laravel`. The main module's declared package name is `states`.

## Run the complete example

From a checkout:

```bash
cd laravel
go run ./examples/orders
```

The example boots a real `laravel.App`, registers the package, applies native
Laravel migrations, creates a typed `Order` through `model.Create`, executes an
authorized transition inside a Laravel transaction, reloads a committed receipt,
and replays the request. Its isolated SQLite database and generated application
key last only for the process. It neither reads your project's `.env` nor starts
a server. The JSON output contains `pending_status: "pending"`, a committed
receipt, `replayed: true`, and the approved model at version 1.

Source: [laravel/examples/orders/main.go](../laravel/examples/orders/main.go).

## Register the package

Compile the machine and create the runtime once during application setup. Use
the same storage settings for the runtime's store and the package's migrations.

```go
storage := sqlstore.Config{} // Infer dialect from the trusted Laravel context.
store := statelaravel.NewStore(storage)
runtime, err := states.NewRuntime(machine, store, binding, states.RuntimeOptions{
    History:     true,
    Idempotency: true,
    Authorize:   authorizeOrder,
    Listener:    statelaravel.Dispatch,
})
if err != nil {
    return err
}

pkg, err := statelaravel.New(statelaravel.Options{
    Storage: storage,
    Migrations: true,
    Machines: []statelaravel.Registration{{Runtime: runtime}},
})
if err != nil {
    return err
}

options.Packages = append(options.Packages, pkg)
```

`Register` adds the registry service, native migrations, and diagnostic
commands. It does not run migrations at startup. Run the application's normal
migration command during deployment. Set `Migrations: false` when your
application manages these tables itself, or `DisableCommands: true` to omit the
console commands. `statelaravel.From(ctx)` retrieves the registered service;
the package can be registered repeatedly during Laravel's collection and boot
steps without accumulating mutable state.

All tables use the context's selected connection. A binding fixes the model
table and columns at startup. An untrusted HTTP payload must never select a
table, column, connection, actor, or tenant. Named connections work by passing
the context returned by `db.Connection(ctx, "name")`.

## Typed model fields and creation defaults

Laravel stores named string types directly. No PHP-style casting layer or base
model inheritance is needed.

```go
type OrderState string

type Order struct {
    ID       string     `json:"id"`
    TenantID string     `json:"tenant_id"`
    State    OrderState `json:"state"`
    Version  int64      `json:"version"`
}

bound, err := statelaravel.BindModel(machine, binding)
if err != nil {
    return err
}

order := Order{ID: orderID, TenantID: trustedTenantID}
if err := bound.InitializeNew(&order.State); err != nil {
    return err
}
return model.Create(ctx, &order)
```

`InitializeNew` applies `Initial` only when explicitly called on a newly created
model. A nonempty value must be a known state. It never runs automatically when
hydrating stored rows. Empty, NULL, and unknown states read from existing rows
are errors for transition execution; they do not silently become the initial
state. Canonical named string values are the default model representation. The
core `StateValue` wrapper is available when explicit Scanner/Valuer validation
or nullable field serialization is desired.

Use the executor for state changes. `model.Save`, bulk updates, raw SQL,
upserts, and other code can bypass the library. The adapter does not pretend a
model hook can prohibit those operations. All other writes affecting guard
decisions must also increment the shared version or use an appropriate lock.

## Transaction ownership

### The executor owns the transaction

```go
result, err := states.Execute(ctx, runtime, approveCommand, request)
```

This starts a native Laravel transaction on the writer. All SQL reads, the
conditional update, handler effects, history, receipts, and configured outbox
records use that same transaction. The returned status is `Committed` only
after its commit succeeds. Calling this form inside an existing transaction is
rejected; use the next form instead of accidentally treating savepoint release
as a final commit.

### The application owns the transaction

```go
err := db.Transaction(ctx, func(txCtx context.Context) error {
    joined, err := store.Join(txCtx)
    if err != nil {
        return err
    }

    result, err := states.ExecuteInTransaction(
        txCtx, runtime, joined, approveCommand, request,
    )
    if err != nil {
        return err
    }
    // result.Status == states.Pending here.
    _ = result
    return nil
})
```

The transition runs in a native savepoint. An operation error rolls back its
own changes and newly registered callbacks even if the surrounding application
handles that error and continues. A failed savepoint cleanup dooms the session,
attempts to roll back its parent, and returns `ErrTransactionDoomed`; the
application must abort that transaction. An outer rollback discards success
events and all database effects. The previously returned `Pending` value is
not a mutable promise and does not change itself to `Committed`; recover a
committed receipt after the outer commit when needed.

Handlers must use their supplied context with `db.Exec`, `db.Table`, or
`model` methods. `sqlstore.SQL(work.Tx)` also exposes the exact transactional
connection for a SQL-based collaborator. **Do not call `db.From(ctx).Pool()`
inside this work:** the pool bypasses the native transaction even when obtained
from a transactional `*db.DB`.

The adapter rejects callbacks registered after a transaction or savepoint has
ended. Laravel v0.2.0 does not expose a public active-frame check, so `Join` and
after-commit registration use a lightweight `SELECT 1` usability probe. Other
queries rely on the framework's own transaction usability checks. Do not keep
a `states.Tx` beyond its scope, share it across goroutines, or pass Laravel's
`AsCommitted` test transactions to this adapter: they intentionally erase the
real after-commit boundary. The integration suite uses real commits instead.

## Events and durable follow-up work

With `Listener: statelaravel.Dispatch`, register native listeners with
`laravel.Listen` for:

| Native event | Emitted when |
| --- | --- |
| `statelaravel.TransitionCommitted` | Any committed transition, including an explicit self-transition |
| `statelaravel.StateChanged` | The stored state code actually changed |

Both carry `Entry states.HistoryEntry`, containing the bounded, filtered audit
envelope rather than a whole model. Receipt replays emit no new event. Events
wait for the outermost commit; they are not emitted when a savepoint is merely
released. The executor attempts both event notifications even when one fails.

A post-commit listener error cannot undo the database work. For owned execution,
the successful result carries `AfterCommitError` and a configured
`ListenerError` observer is notified. With an application-owned transaction,
Laravel's transaction error reporter handles native `AfterCommitError` and
the runtime observer still receives listener failures. Do not retry a saved
transition because a listener failed.

Callbacks live in memory. Use `RuntimeOptions.EventSink` and the SQL outbox
integration for durable work. The application owns publishing, retry policy,
consumer deduplication, and ordering. External HTTP calls and payment provider
requests belong outside the database handler.

## Query and validation helpers

```go
query, err := bound.WhereStates(trustedTenantID, Approved, Paid)
if err != nil {
    return err
}
orders, err := query.OrderBy("id").Get[Order](ctx)
```

`Query` and `WhereStates` produce a native `*db.Query`, enforce the binding's
tenant scope, and hide soft-deleted rows. `WhereStates` checks membership before
constructing SQL; an empty selection matches no rows. It normalizes accepted
aliases to their canonical value. During a storage-code migration, explicitly
handle any still-stored legacy aliases in application migration queries.

Use `StateRule(machine)` for canonical state membership,
`ActionRule(machine)` for known actions, and `ActionFromRule(machine, from)` for
actions with a registered edge from a given state. These wrap Laravel's native
`rule.In`. As with that rule, add `rule.Required` separately for required input.
None of them grants authorization or proves current executability; the executor
rechecks the database version, authorization, and guards within the transaction.

## Diagnostic commands

```text
states:list
states:inspect order.state
states:graph order.state
states:doctor
states:history order.state order-1 --tenant=brand-a --limit=25 --before=10
```

`states:doctor` checks registered binding validity and the presence of required
model columns, plus optional storage tables when migrations are enabled. It
does not certify application permissions, remote services, every stored row, or
other code's compliance with the version contract.

`states:history` is disabled for a registration unless it has an explicit
`Actor` resolver. That resolver must obtain an operator identity from trusted
application context. The runtime then applies its authorizer to the scoped
subject; no CLI flag can impersonate an actor. History is bounded and uses
version keyset pagination. Keep authorization in the runtime as well as at the
HTTP or command boundary.

## Verification and upstream references

The native suite boots Laravel and exercises package registration, migrations,
all diagnostic commands, typed event dispatch, named string validation, scoped
queries, real outer commit/rollback, savepoint rollback, failed cleanup,
idempotent replay, tenant isolation, and closed-transaction rejection. Run it
independently because Go does not recursively test nested modules:

```bash
cd laravel
go test ./...
go test -race ./...
go vet ./...
```

The native integration suite uses Laravel's actual SQLite driver. The separate
SQL adapter acceptance suite and CI exercise the declared SQL dialects against
their actual engines; do not infer extra driver versions from a green SQLite
test.

- [Pinned framework source, v0.2.0](https://github.com/laravel/go-framework/tree/v0.2.0)
- [Package registration](https://laravel.com/go/docs/packages)
- [Transactions, callbacks, and database/sql access](https://laravel.com/go/docs/database)
- [Native model behavior and hooks](https://laravel.com/go/docs/models)
- [Events](https://laravel.com/go/docs/events)
- [Validation](https://laravel.com/go/docs/validation)

The source checkout's nested `replace => ..` is only a development setting;
Go ignores dependency modules' replacement directives. Releases publish both
`v1.0.0` and `laravel/v1.0.0` so the native module resolves the matching root
module when installed by another application.
