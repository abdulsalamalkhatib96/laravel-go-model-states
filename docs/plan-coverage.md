# v1 specification coverage

This maps the approved Arabic specification to shipped implementation. The
specification's release sequence was a delivery proposal; the implementation
ships its v1 scope together, subject to the acceptance workflow.

| Specification area | Implementation and verification |
| --- | --- |
| Typed states/actions and immutable graph | `definition.go`, `graph.go`; invalid graph, cycles, strict reachability and copy tests |
| State pattern without mandatory structs | Named strings plus application interfaces; no per-state model/request globals |
| Serialization/defaults/unknowns | `value.go`, `laravel.Model.InitializeNew`; SQL/JSON/null/alias tests |
| Explicit action and ambiguous target | `NewCommand`, `Machine.TransitionTo`; duplicate/ambiguous-edge tests |
| Guards and operational errors | `execution.go`; business denial versus dependency failure tests |
| Application authorization | Runtime authorizer on execution, replay, receipt and history reads |
| Typed handlers and isolated snapshots | Generic `Work`, JSON clone with exact numbers, `Record.Clone`; nested data/cycle tests |
| Atomic state and related writes | `sqlstore` and native transaction bridge; rollback of handler SQL, history, outbox and receipts |
| Version conflicts/ABA | Scoped CAS plus locks; 100 competing requests and return-to-same-state regression |
| Idempotency | Unique receipt scopes and deterministic fingerprints; 100 same-key requests, input conflict and unknown commit recovery |
| External transaction semantics | Savepoints; pending results, outer rollback, ignored command failure, canceled operation and closed-scope tests |
| Multiple state fields | Shared version; two transitions in one outer transaction and stale second field rejection |
| Tenant/model binding scope | Validated bindings, tenant/soft-delete predicates, physical BindingID, cross-table and tenant isolation tests |
| History and retention | Atomic entries, bounded version-keyset reads, documented application retention policy |
| Events and self-transitions | True outer-commit callbacks, separate state-changed event, visible post-commit errors |
| Transactional outbox | SQL sink and bounded publisher; real failure/redelivery example and tests |
| Laravel package/models/rules/queries | Separate pinned `laravel/` module, bootstrapped framework tests and runnable example |
| Migrations and diagnostic commands | Native migrations; `states:list`, `states:inspect`, `states:graph`, `states:doctor`, `states:history` |
| Documentation and migration | English/Arabic README; guarantees, events, SQL, native integration and existing-status migration guides |
| Actual database matrix | Integration module: SQLite, PostgreSQL 17, MySQL 8.4; required DSNs on release CI prevent skipped databases |
| Test/race/vet/vulnerability gates | `.github/workflows/ci.yml`; release depends on every gate |

The root package combines graph and execution to keep the generic API direct.
History and idempotency contracts are root types rather than empty wrapper
packages. This follows the specification's instruction to avoid unnecessary
package fragmentation. Native integration is a separate module to keep the
core independent of Laravel and its Go 1.27 requirement.

Optional v1 capabilities are implemented and opt-in through runtime settings.
SQL auxiliary migrations create the three supporting tables together; an
application may instead install the relevant additive statements itself.

No claims are made for the explicitly deferred MongoDB adapter, hierarchical
states, bulk transition engine, code generation, workflow scheduler, distributed
saga, UI, Redis locking replacement or framework versions outside the pinned
compatibility matrix.
