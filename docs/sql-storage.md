# SQL storage and transaction guarantees

The root module uses the standard `database/sql` interfaces and does not import a
SQL driver. The integration module pins drivers and runs the same contract against
SQLite, PostgreSQL and MySQL. The native Laravel adapter reuses this SQL layer
through `db.From(ctx)` and the framework's transaction context.

## Create the store

```go
store, err := sqlstore.New(pool, sqlstore.Config{
    Dialect: sqlstore.Postgres, // or MySQL / SQLite
})
if err != nil { return err }
if err := store.Migrate(ctx); err != nil { return err }
```

`pool` must point to the write database. The model's table is owned by your
application; the package creates only `model_state_transitions`,
`model_state_receipts`, and `model_state_outbox`. You can override those table
names at startup. Table and column names are portable, unqualified identifiers
of at most 63 ASCII characters. Values always use bound parameters.

MySQL tables must use InnoDB. The auxiliary tables explicitly select this engine;
the application's model and related tables must also be transactional. Give each
model type a stable `SubjectType`. History and receipt scope includes the
`BindingID`, tenant and subject ID. `BindingID` hashes the subject type, model
table, ID column, tenant column, state column and version column. Two physical
tables with the same logical type and record ID therefore cannot share receipts
or history. Changing this binding identity requires an explicit data migration
if old receipts/history must remain addressable.

The model identity must be unique, normally with a primary key or a unique
`(tenant_id, id)` constraint. Use canonical IDs and suitable case-sensitive
collations for identity columns. Database equality follows the column's declared
semantics. All writes affecting guards must increment the shared version or use
compatible locking; direct writes that skip this protocol are outside the
library's guarantees.

## Row locks and optimistic versions

An execution first loads and locks the tenant-scoped live row, then authorizes,
checks for a receipt, checks the expected version and guards, executes the
handler, and performs a conditional update of state and version. The update
matches both the raw stored state and version. Aliases are resolved only for the
transition graph; the database comparison retains the original stored text.

PostgreSQL and MySQL owned transactions use `READ COMMITTED` and `SELECT ... FOR
UPDATE`. Receipt reads also use a current locking read. This matters when joining
an application-owned MySQL transaction with an older `REPEATABLE READ` snapshot:
a plain consistent receipt read could otherwise miss a newly committed winner.
The lock order is model first, receipt second. PostgreSQL may reject a stale
higher-isolation snapshot with a serialization error; the package preserves that
error instead of silently rerunning the handler.

Updates increment a nonnegative `BIGINT` version exactly once. Multiple state
fields on the same row should share that version if their guards are related.
`RowsAffected == 0` means `ErrVersionConflict`; more than one affected row means
an invalid identity binding and the surrounding transaction must roll back.

No application-wide mutex serializes unrelated models. PostgreSQL/MySQL use row
locks. SQLite has a database-wide writer lock by design.

## SQLite setup

With `github.com/mattn/go-sqlite3`, the recommended DSN is:

```text
file:app.sqlite?_busy_timeout=30000&_journal_mode=WAL&_txlock=immediate
```

Pair this with:

```go
sqlstore.Config{
    Dialect: sqlstore.SQLite,
    SQLiteImmediate: true,
}
```

`SQLiteImmediate: true` is an explicit assertion by the application that **every
transaction begins IMMEDIATE**. It does not configure the driver. With this
setting, loading a locked row requires no extra UPDATE. The integration test
checks an application UPDATE trigger and verifies it fires only for the actual
state update.

The default `SQLiteImmediate: false` works with a standard deferred transaction.
To avoid competing readers failing while upgrading to a writer, `Load(..., true)`
first runs a tenant-scoped `UPDATE table SET version = version`. This acquires the
SQLite writer lock before reading. It also executes applicable UPDATE triggers
inside the transaction. Protect those triggers with an actual-change condition,
or use the immediate option above if extra trigger execution is undesirable.
Rollback removes these effects; a replay through `states.Execute` rolls back its
read/lock transaction without creating another transition.

A busy timeout must be configured on each pooled SQLite connection. Busy timeout
or serialization errors remain errors; handlers are never automatically retried.

## Related writes

A handler must use the provided transaction for related SQL:

```go
connection, err := sqlstore.SQL(work.Tx)
if err != nil { return nil, err }
_, err = connection.ExecContext(ctx, query, args...)
if err != nil { return nil, err }
return states.Changes{"approved_at": now}, nil
```

Use the database's correct placeholders in custom SQL (`$1` for PostgreSQL, `?`
for MySQL/SQLite). `Changes` accepts only the binding's allowlisted `DataColumns`.
It cannot modify the ID, tenant, state, version, or soft-delete columns.

Calling the pool from a handler starts work outside the transaction and is
incorrect. Native Laravel handlers should use `db.From(ctx)`. Avoid network calls
inside a handler; enqueue durable work through the outbox instead.

## Application-owned transactions

Start an owned transaction with `store.Begin(ctx)`, defer rollback, and call
`states.ExecuteInTransaction(ctx, runtime, tx, command, request)`. Its result is
`pending`. It becomes real only when the owner successfully commits.

Each such execution uses a savepoint. The operation context preserves the bound
transaction identity while observing both the operation and outer transaction
cancellation/deadline. Canceling one operation rolls back its savepoint; it does
not itself cancel the outer context. Request values not already present in the
bound context are available as fallbacks.

 If a handler, guard, history insert, receipt
insert or event sink fails, the command's writes and newly registered callbacks
are rolled back to that savepoint. A panic also rolls back the savepoint before
propagating. Ignoring a command's returned error therefore cannot accidentally
commit that command's partial SQL effects. An error while rolling back or
releasing a savepoint marks the owned transaction unusable.

After-commit callbacks run only after the outermost successful commit, never on
savepoint release. Callback failure or panic is represented as `PostCommitError`
for direct transaction callers; `states.Execute` still returns a committed result
and exposes `AfterCommitError`. A failed SQL commit is conservatively reported as
`ErrOutcomeUnknown` with the attempted transition ID. Recover using the same
idempotency key; do not assume rollback after losing the connection during commit.

`sqlstore.Bind` and `Hooks` are for adapter authors. They require an already-bound
transactional connection and savepoint/after-commit implementations. Passing a
connection pool violates that contract; the interface cannot detect it. The
package's native Laravel bridge supplies the correct transaction-scoped object.

## History, receipts and retention

History entries and receipts are inserted in the same transaction as the state
change. The history index supports newest-first keyset pagination with
`BeforeVersion` and a bounded `Limit` (1–100). History reads and receipt reads
respect the binding's tenant and soft-delete scope. A missing or soft-deleted
model does not expose its stored receipt/history through the normal runtime.

Receipts have a unique `(scope_id, key_hash)` key. The stored JSON also retains the
exact key, input fingerprint and result, and validates their scope on read. The
runtime authorizes the caller before returning a receipt or replay. The receipt
snapshot does not replace the current model state; newer transitions can have
occurred since the original operation.

No automatic deletion is enabled. The application owns retention. Expiring or
deleting receipts ends their duplicate-suppression guarantee, so choose a window
that covers webhook retries, queue redelivery and client retries. `created_at`
(receipts) and `occurred_at` (history/outbox) are UTC Unix microseconds. Use an
explicit, bounded maintenance job and a domain-approved retention policy.

The SQL history is an application audit trail, not a cryptographic tamper-proof
ledger. Direct database administrators can edit it.

## Durable outbox

Enable `sqlstore.OutboxSink{Config: store.Config()}` on the runtime. It writes the
stable event ID and a minimal event envelope on the transition's own connection.
The pending index avoids scanning all published rows for every worker batch.

A trusted system worker can call `store.PublishPending(ctx, 100, publish)`.
Publishing runs outside SQL transactions. Only after the destination acknowledges
the event does the worker mark it published. A crash between those two actions
can deliver the same event again; consumers must deduplicate by `Event.ID`.
Multiple concurrent workers can also deliver duplicates. Use the subject,
state field and new version to detect old or out-of-order messages if your
consumer requires ordering. No exactly-once delivery is claimed.

The included [outbox example](../integration/examples/outbox/main.go) demonstrates
this write/commit/publish boundary with a real SQLite database.

## Run the real database contracts

The integration module requires Go 1.25 or newer and a C compiler for the SQLite
driver. The native Laravel module requires Go 1.27 or newer.

```bash
cd integration
go test -race -count=1 ./...
```

SQLite runs automatically. To run all three engines:

```bash
export MODEL_STATES_POSTGRES_DSN='postgres://postgres:postgres@127.0.0.1:5432/model_states?sslmode=disable'
export MODEL_STATES_MYSQL_DSN='root:mysql@tcp(127.0.0.1:3306)/model_states?parseTime=true'
export MODEL_STATES_REQUIRE_DATABASES=1
go test -race -count=1 ./...
```

Use isolated test databases. The tests create and drop uniquely named tables.
`MODEL_STATES_REQUIRE_DATABASES=1` makes a missing database DSN fail instead of
skip. CI sets this switch for its PostgreSQL/MySQL service-container job.
The suite exercises the 100-request contention/replay scenarios through both the
storage contract and the public runtime, rollback of related SQL and trusted
history, tenant/soft-delete boundaries, ABA and shared versions, native snapshot
receipt semantics, after-commit listener failure, and outbox redelivery.
