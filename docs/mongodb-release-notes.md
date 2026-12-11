# MongoDB adapter v0.1.0-beta.1

Optional independent Go module for MongoDB 7/8 replica sets, official MongoDB Go driver v2.10.1, and Model States core v1.1.0. Includes transactional state/version CAS, idempotency receipts, history, post-commit notifications and a durable outbox.

```sh
go get github.com/abdulsalamalkhatib96/laravel-go-model-states/mongostore@v0.1.0-beta.1
```

Beta: MongoDB does not support savepoints. No automatic handler retries, standalone transaction support or exactly-once event delivery. See docs/mongodb.md for configuration and limitations. All release gates run on the tagged commit.
