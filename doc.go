// Package states implements typed model state transitions with explicit
// transaction ownership, optimistic version checks and optional audit history,
// idempotency, authorization and transactional event sinks.
//
// Compile definitions once at startup, bind a Runtime to a trusted model
// Binding and Store, then construct typed Commands with NewCommand. Execute
// owns the commit boundary; ExecuteInTransaction returns a pending result and
// protects the command with a savepoint. Check is advisory and never replaces
// the checks inside Execute.
//
// All database writes performed by handlers must use Work.Tx. External calls
// belong in an outbox worker or a post-commit listener. State, version, handler
// effects, history and receipts commit or roll back together. Every other
// writer of guard-relevant model data must respect the shared row version or
// compatible locking discipline.
//
// The root module has no third-party dependencies. Package memory is a
// non-durable reference/test adapter, sqlstore provides database/sql adapters,
// and the separately versioned laravel module integrates Laravel Go.
package states
