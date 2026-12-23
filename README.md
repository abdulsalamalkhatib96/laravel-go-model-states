# ![Laravel Go Model States • Transactional state changes](https://raw.githubusercontent.com/abdulsalamalkhatib96/abdulsalamalkhatib96/main/banners/model-states.png)

[![Tagged v1.2.0](https://img.shields.io/badge/tag-v1.2.0-096879?style=flat-square)](https://github.com/abdulsalamalkhatib96/laravel-go-model-states/tree/v1.2.0)
[![CI on main](https://github.com/abdulsalamalkhatib96/laravel-go-model-states/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/abdulsalamalkhatib96/laravel-go-model-states/actions/workflows/ci.yml)
[![License MIT](https://img.shields.io/badge/license-MIT-14324c?style=flat-square)](LICENSE)

[Example](#run-a-complete-example) · [All 14 packages](https://github.com/abdulsalamalkhatib96/abdulsalamalkhatib96/blob/main/PACKAGES.md) · [Releases](https://github.com/abdulsalamalkhatib96/laravel-go-model-states/releases) · [Issues](https://github.com/abdulsalamalkhatib96/laravel-go-model-states/issues)

| Tagged version | Go module | Laravel Go target | Status |
| --- | --- | --- | --- |
| [v1.2.0](https://github.com/abdulsalamalkhatib96/laravel-go-model-states/tree/v1.2.0) | 1.23.0+ | v0.3.0 · separate module | Stable core · native adapter · MongoDB beta |

Typed model lifecycles with transactional persistence, version conflicts,
authorized idempotent retries, audit history, and durable outbox integration.

[العربية](README.ar.md) · [Laravel Go integration](docs/laravel.md) ·
[Guarantees](docs/guarantees.md) · [SQL storage](docs/sql-storage.md) ·
[Events and idempotency](docs/events-and-idempotency.md)

## What it provides

- Immutable, indexed transition graphs with named string states and actions.
- Explicit guards, typed handlers, and application authorization callbacks.
- State and version CAS updates on the same connection as related writes.
- Shared row versions across multiple state fields; explicit self-transitions.
- Atomic history and idempotency receipts, scoped to the physical binding,
  tenant, subject and state field.
- Savepoints for application-owned transactions, with **pending** results.
- Commit-aware events, observable notification errors, and a transactional
  outbox with a bounded at-least-once publisher.
- Native Laravel Go package registration, migrations, queries, validation,
  events, and five diagnostic commands.
- SQL/JSON state values, explicit nullability, legacy aliases, and Mermaid
  export. Unknown stored states are never silently replaced with defaults.

This is a model state-transition library. Long-running workflows, distributed
sagas, hierarchical statecharts and an administration dashboard are outside the v1 scope. An optional [MongoDB adapter preview](docs/mongodb.md) supports owned transactions, scoped history, receipts and outbox, but not nested savepoints.

## Install

Core and SQL adapters (Go **1.23+**, no third-party module dependencies):

```bash
go get github.com/abdulsalamalkhatib96/laravel-go-model-states@v1.2.0
```

Native integration (Go **1.27+**, pinned to **go.laravel.com v0.3.0**):

```bash
go get github.com/abdulsalamalkhatib96/laravel-go-model-states/laravel@v1.2.0
```

For MongoDB (independent beta adapter):

```sh
go get github.com/abdulsalamalkhatib96/laravel-go-model-states/mongostore@v0.1.0-beta.1
```

The Laravel adapter is a separate Go module. Plain Go applications do not
download the framework. Applications choose and register their SQL driver.

## Run a complete example

```bash
git clone https://github.com/abdulsalamalkhatib96/laravel-go-model-states.git
cd laravel-go-model-states
go run ./examples/orders
```

Expected output:

```text
draft -> confirmed; version 1; committed
same receipt: true; replayed: true
history entries: 1
```

The [Orders example](examples/orders/main.go) uses the non-durable `memory`
reference adapter. The [native Laravel example](laravel/examples/orders/main.go)
boots a real framework application with SQLite:

```bash
cd laravel
go run ./examples/orders
```

The basic API is deliberately small:

```go
type State string
type Action string
type ApproveInput struct { Reason string }

machine, err := states.Compile(states.Definition[State, Action]{
    Name: "withdrawal.state", Revision: 1, Initial: "pending",
    States: []State{"pending", "approved", "rejected"},
    Terminal: []State{"approved", "rejected"},
    Transitions: []states.Edge[State, Action]{
        {From: "pending", Action: "approve", To: "approved"},
        {From: "pending", Action: "reject", To: "rejected"},
    },
})
// Handle err, then construct a Runtime with your trusted Binding and Store.

approve, err := states.NewCommand(machine, Action("approve"),
    states.CommandOptions[State, Action, ApproveInput]{
        Handler: func(ctx context.Context,
            work states.Work[State, Action, ApproveInput],
        ) (states.Changes, error) {
            return states.Changes{"reason": work.Input.Reason}, nil
        },
    },
)
// Handle err. Runtime and command are constructed once at application startup.

result, err := states.Execute(ctx, runtime, approve,
    states.Request[ApproveInput]{
        Subject: states.Subject{ID: withdrawalID, TenantID: trustedTenantID},
        ExpectedVersion: 12,
        IdempotencyKey: requestID,
        Actor: authenticatedActor,
        Input: ApproveInput{Reason: "Review completed"},
    },
)
```

`result.Status == states.Committed` confirms the commit boundary. If
`errors.Is(err, states.ErrOutcomeUnknown)`, query the receipt or retry with the
**same** idempotency key and semantic input. Do not invent a new payment attempt.

`result.AfterCommitError` can report a notification failure even when `err` is
nil: the transition was saved. Durable follow-up belongs in the outbox.

## Public API

| API | Contract |
| --- | --- |
| `Compile`, `Machine.ParseState` | Validate graph and stored codes; defensive copies |
| `Machine.TransitionsFrom`, `Machine.TransitionTo` | Inspect edges; ambiguous destinations fail |
| `NewStateValue`, `NewNullableStateValue` | Validated SQL and JSON representation |
| `NewRuntime`, `NewCommand` | Bind trusted storage and typed input/handlers |
| `Check` | Advisory permission/guard check; never executes a handler |
| `Execute` | Own transaction; return after actual commit |
| `ExecuteInTransaction` | Savepoint isolation; result stays pending |
| `Runtime.GetReceipt` | Authorized outcome recovery without repeating a handler |
| `Runtime.History` | Authorized, tenant-scoped version-keyset pagination |
| `Machine.ExportMermaid` | Deterministic documentation graph |
| `sqlstore.SQL` | Access the exact transactional connection for related writes |
| `sqlstore.OutboxSink`, `Store.PublishPending` | Durable events and bounded delivery attempts |

## Compatibility and verification

| Component | Compatibility contract |
| --- | --- |
| Core, graph, memory, SQL builder | Go 1.23+; CI covers 1.23, 1.26 and 1.27 |
| Laravel integration | Go 1.27+, **go.laravel.com v0.3.0** |
| SQLite integration | Real SQLite through `mattn/go-sqlite3 v1.14.53` |
| PostgreSQL integration | PostgreSQL 17 through `pgx/v5 v5.13.0` |
| MySQL integration | MySQL 8.4/InnoDB through `go-sql-driver/mysql v1.11.0` |
| Integration-test module | Go 1.25+ because of its test-driver versions |

The release workflow requires successful real-database contracts, native
framework tests, race tests, vet and vulnerability analysis before publishing
both module tags. See the linked CI run for a particular release's evidence.
Other framework versions and MariaDB are not claimed as tested by this release.

## Examples and documentation

- [Orders](examples/orders/main.go): state, version, typed input, idempotency,
  and history.
- [Withdrawals](examples/withdrawals/main.go): guard, actor policy, audit
  metadata, and approval versus actual payment.
- [Transactional outbox](examples/outbox/README.md): durable storage, simulated
  broker failure, redelivery, and no repeated handler.
- [Native Laravel application](docs/laravel.md): models, package registration,
  transactions, rules, scopes, events, migrations and commands.
- [Execution and concurrency guarantees](docs/guarantees.md).
- [Idempotency, retention and event delivery](docs/events-and-idempotency.md).
- [Migrating existing status fields](docs/migration.md).
- [Plan coverage](docs/plan-coverage.md) and [original specification](docs/specification-ar.md).

## Design constraints that matter

The application supplies authenticated actors and trusted tenant identities.
If `RuntimeOptions.Authorize` is nil, the application must already enforce
authorization. Validation is not authorization.

All other writers of guard-relevant data must increment the shared version or
use compatible locks. A model hook cannot protect raw SQL or bulk writes.
Handlers must use `Work.Tx`, never a separate connection pool. They must not
send email, charge a provider, or perform another external irreversible effect.

Memory storage is a test/reference implementation and does not survive process
exit. SQLite serializes database writers; see its transaction and trigger notes
in the SQL guide. The library never automatically retries a handler.

MIT licensed. See [CONTRIBUTING](CONTRIBUTING.md) for verification and release
commands, and [SECURITY](SECURITY.md) for private vulnerability reporting.
