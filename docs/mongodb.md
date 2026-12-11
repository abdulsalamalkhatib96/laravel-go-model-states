# MongoDB adapter (v0.1.0-beta.1)

The optional `mongostore/` module uses the official MongoDB Go driver v2.10.1 without importing it into the dependency-free root or native SQL adapter. Install with `go get github.com/abdulsalamalkhatib96/laravel-go-model-states/mongostore@v0.1.0-beta.1`. It requires core v1.1.0. CI exercises replica sets on MongoDB 7.0 and 8.0; a standalone mongod cannot provide the required transactions. Configure replica-set/sharded deployment, majority write concern, least privilege, TLS and application-owned client lifecycle.

```go
store, err := mongostore.New(database, mongostore.Config{ObjectID: true})
if err != nil { return err }
if err := store.Migrate(ctx); err != nil { return err }
// Construct a normal states.Runtime with store.
// Enable History, Idempotency, and EventSink: mongostore.OutboxSink{Store: store}.
```

Binding.Table denotes the model collection. Binding.IDColumn must be `_id`, either a string or canonical lowercase ObjectID hex with ObjectID enabled. State and tenant fields are scalar strings, version is a BSON int32/int64, and soft deletion hides non-null deleted-at fields. Only declared flat data fields can be patched. The adapter refuses auxiliary collection names as model collections. Never derive bindings from untrusted input.

Use states.Execute, which owns the MongoDB transaction. **MongoDB does not support savepoints**: ExecuteInTransaction and Tx.Atomic deliberately reject before calling a handler. Nested driver sessions are also refused. The transaction uses snapshot reads, majority writes and state/version CAS. MongoDB does not provide SQL SELECT FOR UPDATE; concurrent contenders can execute rollback-safe handlers before the server detects a write conflict. The adapter never replays a handler. Only the committed winner persists model changes, related writes, receipt, history and outbox. Retry a transient conflict only after reconciliation, using the same idempotency key and semantic input. A commit error is treated conservatively as outcome unknown. Never run external payment, email or network effects inside a handler.

For related writes, `db, err := mongostore.Database(work.Tx)`, then use the handler context or Work.Tx.Context() on database calls; using another context bypasses the transaction and violates the contract. All operations in a session are sequential. Every other writer of guard-relevant fields must increment the shared version.

Runtime history and receipt lookups are tenant-scoped and require a visible subject. The outbox has bounded at-least-once delivery with stable event IDs; consumers deduplicate and track version for ordering. Multiple publishers can deliver duplicates. Mark only after acknowledgment. Retention and reconciliation remain operator responsibilities.

```sh
cd mongostore
MODEL_STATES_MONGO_URI='mongodb://localhost:27017/?replicaSet=rs0' MODEL_STATES_REQUIRE_MONGO=1 go test -race -count=1 ./...
```

This preview does not certify financial production workloads, arbitrary cluster failure scenarios, or a native Laravel MongoDB model mapper.
