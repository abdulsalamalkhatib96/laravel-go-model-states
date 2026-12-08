# Model States Implementation Plan

> **For agentic workers:** Execute the approved attached specification in coordinated tasks, retaining the shared contracts in `contracts.go`. User authorization includes implementation and GitHub publication.

**Goal:** Typed, authorized model transitions with transactional persistence, concurrency protection, idempotency, history, events and Laravel Go integration.

**Architecture:** A dependency-free root package owns immutable graph definitions and typed execution. SQL adapters and a separate pinned Laravel module implement the same transaction contract. Handlers receive only the transactional connection and an isolated snapshot.

**Tech Stack:** Go 1.23+ core; Go 1.27 and go.laravel.com v0.2.0 native integration; database/sql; SQLite, PostgreSQL and MySQL.

**Spec:** `docs/specification-ar.md`.

## Global Constraints

- Public module: github.com/abdulsalamalkhatib96/laravel-go-model-states; package states; MIT.
- No unconditional state changes, automatic handler retries, swallowed history failures, or network effects inside handlers.
- Every SQL operation must use the same transaction and trusted binding/tenant.
- Pending external transactions must never be described as committed.
- Advertise only actually verified compatibility; release v1 only after its acceptance checks.

## Review Focus

- Concurrent identical requests: exactly one handler and durable receipt, authorized replay for the others.
- An external caller ignores an execution error: savepoint rollback must still remove every partial write and callback.
- Input and snapshot maps/pointers: handlers and listeners must not mutate caller data or later callbacks.
- Multiple state fields: same row version and tenant scope protect cross-field decisions.
- Lost commit response: preserve uncertainty and provide receipt recovery, never silently retry the handler.

## Task 1: Graph and serialization

Files: definition.go, graph.go, value.go, errors.go and focused tests.
Interfaces: Compile, Machine queries, typed StateValue, sentinel classifications.
- [ ] Test invalid definitions, unreachable strict mode, aliases, ambiguity and copying.
- [ ] Implement indexed immutable graph and SQL/JSON conversion.
- [ ] Verify go test and fuzz seeds, add lookup benchmark.

## Task 2: Execution and reference store

Files: contracts.go, binding.go, runtime.go, execution.go, memory/* and tests.
Interfaces: NewRuntime, NewCommand, Execute, Check, ExecuteInTransaction, GetReceipt, History.
- [ ] Pin transaction, callback, typed input and deep-copy contracts.
- [ ] Implement authorization on all reads/replays; guards with distinct operational errors.
- [ ] Implement CAS, transactional history/receipts/outbox, pending/committed/unknown outcomes.
- [ ] Test 100 concurrent requests, ABA, denial, failure rollback, metadata and caller isolation.

## Task 3: SQL persistence

Files: sqlstore/* and integration/*.
Interfaces: New, Bind, SQL, Migrate, OutboxSink and dialects.
- [ ] Implement validated identifiers and tenant/soft-delete predicates.
- [ ] Implement row locking, CAS and portable transactional history/receipt schema.
- [ ] Implement savepoints and true outer-commit callbacks, including callback failures.
- [ ] Execute acceptance suite on actual SQLite, PostgreSQL and MySQL before claiming support.

## Task 4: Native Laravel adapter

Files: laravel/* nested module, native tests and migration integration.
Interfaces: native package registration, transaction bridge, query/validation helpers, diagnostic commands.
- [ ] Read pinned v0.2.0 source; implement bridge using transaction context.
- [ ] Add framework bootstrap smoke/integration test and external rollback coverage.
- [ ] Compile and run against pinned framework.

## Task 5: Developer experience and release

Files: README.md, README.ar.md, docs/*, examples/*, .github/workflows/*, LICENSE, CHANGELOG.md.
- [ ] Runnable orders, withdrawals and outbox examples with safe external-effect boundary.
- [ ] Document guarantees, SQL setup, permissions, retention, legacy migration and support matrix.
- [ ] Run normal/race/vet, database integration, native integration and vulnerability checks.
- [ ] Independent whole-project review and focused fixes.
- [ ] Publish complete verified tree to existing empty repository; verify remote commit and CI.

## Decisions

- Root execution stays in package states so typed Execute/Command APIs do not require circular imports; package count follows the spec's small-core guidance.
- Native integration is a nested module to keep the core dependency-free and avoid forcing framework/toolchain upgrades on plain Go users.
- User has explicitly authorized the full plan and GitHub upload; no additional planning approval is needed.
