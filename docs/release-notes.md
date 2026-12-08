# Laravel Go Model States 1.0.0

Typed model transitions with atomic persistence, version/CAS protection,
authorization, guards, typed handlers, history, idempotency and outbox events.

## Installation

```bash
go get github.com/abdulsalamalkhatib96/laravel-go-model-states@v1.0.0
go get github.com/abdulsalamalkhatib96/laravel-go-model-states/laravel@v1.0.0
```

The core requires Go 1.23+. The native adapter requires Go 1.27 and pins
`go.laravel.com v0.2.0`. The root and native module tags identify the same
verified commit.

## Verification gate

This release is created only after the CI jobs succeed for core tests/race/vet,
actual SQLite/PostgreSQL 17/MySQL 8.4 contracts, native Laravel tests and examples,
and vulnerability analysis. The contract suite includes both 100-request
concurrency scenarios, ABA, callback/savepoint rollback, idempotent replays,
authorization, tenant/binding isolation and uncertain-commit recovery.

Read the guarantees and migration guides before replacing an existing status
field. Database writes outside the executor must coordinate their row version
or locks. External effects use the outbox; delivery is at least once and
consumers must deduplicate. MongoDB and workflow/saga engines are outside v1.
