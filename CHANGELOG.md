# Changelog

## 1.2.0

- Test and pin the native adapter on go.laravel.com v0.3.0. No schema changes. Keep the earlier adapter for applications pinned to v0.2.0.

## 1.1.0

- Typed ActionsFrom graph API and transition ID UTF-8 validation with rollback tests.
- Patched Go CI toolchain and security dependencies.
- Optional separately versioned MongoDB adapter v0.1.0-beta.1 with replica-set transactions, CAS, scoped history, receipts and outbox.

## 1.0.0

Initial implementation of the approved model-state v1 specification.

- Added immutable typed state/action graphs, aliases, validated SQL/JSON values,
  reachability diagnostics and Mermaid export.
- Added typed commands, isolated guards and handlers, authorization, version
  checks and CAS persistence.
- Added SQLite, PostgreSQL and MySQL transaction adapters with savepoint
  isolation, current receipt reads and commit outcome tracking.
- Added scoped audit history, idempotent receipts, atomic outbox storage and a
  bounded at-least-once publisher.
- Added application-owned transaction execution, shared row versions for
  multiple fields, cancellation propagation and closed-scope rejection.
- Added native Laravel Go v0.2.0 registration, models, rules, queries, migrations,
  event dispatch and diagnostic commands in a separate module.
- Added English/Arabic guides, runnable examples, real database acceptance
  contracts and a verification-gated release workflow.

Framework compatibility is pinned; future Laravel upgrades are reviewed and
tested independently of the core API.
