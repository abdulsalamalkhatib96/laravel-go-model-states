# Durable outbox example

The executable is in the integration module so SQLite's driver is not a
dependency of the core library:

```bash
cd integration
go run ./examples/outbox
```

See [the runnable source](../../integration/examples/outbox/main.go) and the
[event guarantees](../../docs/events-and-idempotency.md). The example writes
state, history, idempotency receipt and outbox rows in one SQLite transaction,
simulates a delivery failure, retries the pending events and shows that the
transition handler ran only once. Production consumers deduplicate event IDs.
