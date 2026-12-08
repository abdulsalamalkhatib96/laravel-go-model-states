# Execution and concurrency guarantees

## Graph and runtime

`Compile` copies the definition and builds direct indexes. It rejects duplicate
states, unknown edges, conflicting `(from, action)` pairs, outgoing terminal
edges, bad aliases and absent initial states. Cycles and explicitly registered
self-transitions are supported. Unreachable states produce diagnostics; set
`Strict: true` to reject them. Definitions cannot store a request actor or a
mutable model instance.

States and actions are named string types. Casting `State("unknown")` does not
validate it: use `ParseState` or the state wrapper. `TransitionTo` is graph
inspection and rejects multiple actions for the destination. Execute the
selected typed command explicitly; the library never guesses its handler.

The root package contains graph and execution together so its generic APIs do
not require circular imports. Storage implementations depend on its contracts.
The native framework integration is independently versioned in `laravel/`.

## One owned execution

1. Validate the immutable binding, subject, version, input and metadata.
2. Begin a write transaction and load the scoped model under a lock.
3. Authorize the current actor, including on replay.
4. Look for an existing idempotency receipt before comparing versions.
5. Validate current stored state, expected version and graph edge.
6. Re-evaluate guards using independent input and record snapshots.
7. Run the handler on the same transactional connection.
8. CAS the **raw stored state and version**, applying only allowed data columns.
9. Insert enabled history, event-sink records and idempotency receipt.
10. Commit, then run local notifications.

Any pre-commit failure rolls back all these database effects. History failure
is never ignored. A handler can return an operational error; it is preserved
through `errors.Is`/`errors.As`. Guards return `Deny("business_code")` for an
expected rejection and an actual error for evaluation failures.

User callbacks must not write through another database pool. Obtain related
SQL via `sqlstore.SQL(work.Tx)`. The adapter cannot stop application code from
violating that contract. It also cannot transactionally undo network calls.

## Version and locking

The model has a signed, nonnegative 64-bit version. A successful transition
increments it once, including a self-transition. The maximum signed value is
rejected to avoid overflow. The conditional update includes tenant, primary
key, soft-delete predicate, raw state and expected version.

A transition from pending to processing and back to pending does not let an
old version succeed: the new version detects the ABA sequence. Changes to
amount, verification or other guard inputs made by another code path must also
increment the version or follow the same locking discipline.

Use one version across payment, fulfillment and return state fields on the
same row when their rules interact. Execute several related commands inside
one outer transaction, passing the newly returned version to the next command.
Treat the aggregate operation as committed only after that outer commit.

Related resources such as inventory and wallets need their own coordinated
locks, CAS updates or constraints. Locking an order does not lock its wallet.
Acquire multiple resources in a consistent order; deadlocks remain ordinary
database errors. No adapter automatically repeats a handler after a deadlock.

## External transaction ownership

```go
tx, err := store.Begin(ctx)
if err != nil { return err }
defer tx.Rollback(context.WithoutCancel(ctx))

pending, err := states.ExecuteInTransaction(ctx, runtime, tx, command, request)
if err != nil { return err }
// pending.Status is states.Pending. A savepoint has been released, not committed.
if err = tx.Commit(ctx); err != nil { return err }
// Now the enclosing unit of work has committed.
```

For native `db.Transaction`, use `laravel.Store.Join` with the transactional
context. An ordinary `Execute` call inside a native transaction is rejected so
a nested savepoint cannot be mislabeled as committed.

Each command uses a savepoint. If it fails and the application accidentally
ignores the error, its partial writes and callbacks are still removed. A
failure to roll back/release a savepoint dooms the transaction; do not continue
or attempt a successful outer commit. Panics roll back and are rethrown.

Transaction handles and child scopes are not goroutine-safe. Do not capture a
child scope and reuse it after its callback returns. Caller cancellation and
deadlines must propagate into handlers and writes; a canceled command cannot
quietly become a successful pending result.

## Outcomes and notifications

| Situation | Result |
| --- | --- |
| Owned transaction commits | `Status == Committed`, nil execution error |
| Existing receipt replays | Original transition ID/version; `Replayed == true` |
| Outer transaction still open | `Status == Pending` |
| Commit response is ambiguous | `Status == OutcomeUnknown`, `ErrOutcomeUnknown` |
| Listener fails after commit | Committed result, separate `AfterCommitError` |
| Self-transition | One `TransitionCommitted`; no `StateChanged` |

A failed callback never reverses a completed commit. `ListenerError` can report
notification failures to monitoring; callbacks that panic are contained and
reported as failures. Both transition events are attempted. Reliable delivery
requires an outbox, because an in-memory after-commit callback can be lost on
process termination.

## Isolation, trusted inputs and bounds

Bindings validate portable SQL identifiers at startup. `DataColumns` is an
allowlist for both loaded data and handler patches; identity, state, tenant,
version and soft-delete columns cannot be patched through it. Subject IDs and
tenant IDs are canonical application identities, not arbitrary user input.

Audit scope includes `Binding.Identity()`, tenant and subject. Binding identity
hashes the model type, table, key/tenant columns, state field and version field.
Two physical tables cannot replay each other's receipts even if public type
names and record IDs match. Changing identity columns requires migrating retained
audit scope identifiers too. The database connection selects the physical
database, so it must also come from trusted configuration/context.

Every runtime history/receipt read first loads and authorizes the current
subject. Deleted or cross-tenant records are hidden. Internal outbox workers
and raw SQL adapter methods are trusted system interfaces, not user endpoints.

Input is deep-cloned through JSON by default. Prefer concrete input structs;
JSON interface/map numbers decode as `json.Number` to preserve exact values,
including integers larger than 2^53; concrete typed numeric fields keep their types.
Supply `CloneInput` for non-JSON or type-sensitive values and ensure it returns
an independent copy. Record snapshots independently copy maps, slices,
pointers and byte slices. Database data must not contain active resources such
as file handles, channels or mutable unexported resource state.

Metadata is filtered against `MetadataKeys` (default: retain nothing) and is
limited to 4096 encoded bytes by default. Reason is limited to 4096 bytes,
subject/tenant/actor IDs and idempotency keys to 200 bytes, actor type to 128
bytes, and correlation ID to 200 bytes. History pages are bounded to 100 rows.

## Deliberate limits

The executor does not infer payment success, undo a prior transfer by changing
a string, repair unknown states on read, protect arbitrary bulk SQL, coordinate
distributed transactions or guarantee exactly-once event delivery. Compensating
actions are explicit new graph transitions with new versions and audit entries.
