# Idempotency, history, and events

## Receipts

Enable `RuntimeOptions.Idempotency` and supply a nonempty key to opt a command
into deduplication. An enabled runtime can still execute without a key; that
particular command has no replay guarantee. Supplying a key to a disabled
runtime returns `ErrUnsupportedCapability` rather than silently ignoring it.

The unique database key covers a hashed physical binding/tenant/subject scope
and a hash of the request key. The receipt contains the original request key,
fingerprint and result. State, receipt, history and outbox commit together.

The default fingerprint includes machine name, action, expected version, actor,
reason, and JSON-encoded semantic input. A changed key payload returns
`ErrIdempotencyConflict`. Correlation ID and permitted observational metadata
are not semantic inputs. A custom `Fingerprint` must be deterministic and
must include every input that affects the business operation. It cannot remove
the executor's binding to action, version and actor.

Replays authorize the current caller and return the original transition ID,
state/version outcome and occurrence time. They do not rerun guards or handlers,
append audit records, or emit another event. Authorization is deliberately
checked again after a deployment or permission change. Definition revision is
recorded in the original receipt; a retry does not silently rewrite its history.

If the connection disappears during COMMIT, `ErrOutcomeUnknown` means the
application must investigate. Use `runtime.GetReceipt(ctx, subject, actor, key)`
or repeat the exact command with the same key. A missing receipt alone is not
proof of failure while the original transaction might still be running.

## Retention

Receipts do not expire automatically. The application chooses retention to
cover its longest client, webhook and job retry window. A trusted maintenance
job may delete older receipt rows using the indexed scope/key and `created_at`
Unix-microsecond field, preferably in bounded batches. Add a timestamp index if
your retention scan volume requires one. After deletion, the library cannot
promise that old keys still deduplicate; the current state/version may reject
the request, but that is a different guarantee.

History retention is independently configured by the application. Historical
entries contain the original binding, definition revision, action, actor,
reason, correlation ID, filtered metadata and before/after versions. They are
immutable records of committed transitions, not a list of rejected attempts.
Use `HistoryQuery{BeforeVersion: last.NewVersion, Limit: 50}` to read another
page without loading the whole audit trail.

## Local notifications

`TransitionCommitted` is emitted for every successful transition.
`StateChanged` is additionally emitted when the stored value actually changes.
A real self-transition increments the version but does not claim the state
text changed. Legacy-alias normalization retains the raw `From` value in the
audit entry, so a canonicalizing write is observable.

Events contain only the transition entry. They never serialize the whole model.
Local listeners run after the outermost commit; rollback discards callbacks.
One failing listener does not prevent attempting the other event for the same
transition. Observe errors via `Result.AfterCommitError` and `ListenerError`.

## Transactional outbox

```go
options := states.RuntimeOptions{
    History: true,
    Idempotency: true,
    EventSink: sqlstore.OutboxSink{Config: config},
}
```

Run the store migrations before enabling the sink. The `Config` must match
the transaction's adapter config. Both events are inserted with stable IDs:
`<transition-id>:transition` and `<transition-id>:state`.

Run a separate trusted worker:

```go
sent, err := store.PublishPending(ctx, 100,
    func(ctx context.Context, event states.Event) error {
        return broker.Publish(ctx, event.ID, event)
    },
)
```

The worker loads a bounded batch, sends events outside the database transaction
and marks each one published only after acknowledgement. It stops on the first
failure. The caller controls scheduling, backoff, dead-letter handling and
monitoring. Multiple workers and a crash after acknowledgement can redeliver
an event. Consumers need a durable deduplication mechanism using `event.ID`.

Delivery is **at least once**. Do not rely on different workers preserving event
order; track binding, subject, state field and version if order matters. Store
the deduplication record in the same local transaction as the consumer's effect.

For payment submission, consume only the relevant `TransitionCommitted` event
with action `submit`. Do not submit twice by separately processing its
`StateChanged` event. Use the provider's own idempotency key for external calls.
An HTTP timeout does not establish payment failure: reconcile using the
provider's reference, then execute a trusted confirmation command.

Run the [complete failure/redelivery example](../examples/outbox/README.md).
