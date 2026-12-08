# Migrating an existing status column

1. Inventory every stored code, empty string and NULL. Define canonical states
   explicitly; do not default an unknown existing value to the initial state.
2. Add a non-null signed BIGINT version column, backfilling zero in bounded
   application migrations. Add an index/primary key matching tenant + ID.
3. Name the model binding and columns. Use canonical IDs and a database collation
   consistent with their application identity semantics.
4. Define typed states/actions and compile the graph at startup. Apply
   `InitializeNew` only on your new-model creation path, never hydration.
5. Route state changes through typed commands and migrate related business
   writes into handlers using the same transaction.
6. Update other writers of guard-relevant data to increment the shared version
   or acquire compatible locks. Bulk updates and direct SQL bypass hooks.
7. Install optional history/receipt/outbox tables, then enable those runtime
   options. MySQL DDL is not atomic; run migrations before enabling traffic.
8. Deploy readers that understand new states before new writers start using them.

## Temporary legacy aliases

```go
Aliases: map[State]State{"old_approved": "approved"},
```

Aliases must point directly to canonical states; chains/cycles and collisions
are rejected. Graph lookup canonicalizes the state. The SQL CAS still compares
the **raw** value read from the row, and history preserves that raw `From`.
New transitions write the canonical target. Once all old values, jobs and
rolling-deployment readers are handled, remove the alias in a planned change.

The validated `StateValue` SQL/JSON wrapper rejects empty and unknown values.
Only `NewNullableStateValue` accepts NULL. A NULL/empty current model state is
not an executable transition source; initialize or migrate it explicitly.

## Definition and schema evolution

`Definition.Revision` tracks a lifecycle definition; `Record.Version` protects
one row against concurrent updates. They are different counters. Increment the
definition revision when changing business meaning; keep stored codes stable
across Go renames and file moves. History remains a record of the old meaning.

Changing a command's meaning requires reviewing queued requests and old
idempotency keys. When old and new inputs are not semantically compatible,
introduce a new action code and a new command type.

Renaming a table, key, tenant, state or version column changes
`Binding.Identity()`. Retained receipts, history and outbox data must be migrated
to the new namespace if they should remain available through that binding.
Changing only `DataColumns` does not change its identity. Keep backups and test
the data migration on representative records before switching application code.

## Reversing a business action

There is no generic `RollbackState` operation. A completed payment cannot be
undone by restoring a text value. Define a compensating action, guard it,
perform its actual business effects, and append a new version/history entry.
Pre-commit transaction rollback and post-commit compensation are distinct.
