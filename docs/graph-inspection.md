# Typed graph inspection

Call `machine.ActionsFrom(currentState)` to list graph-defined actions. The result is an independent typed slice; aliases resolve to canonical states, unknown states return an error, and terminal states return an empty slice.

These are graph candidates, not authorized actions. Use application policy and `Check` where appropriate. `Execute` always re-evaluates authorization and guards inside the transaction.

Generated transition IDs must be nonempty, at most 128 bytes and valid UTF-8. Invalid IDs roll back rather than create inconsistent serialized audit identifiers.
