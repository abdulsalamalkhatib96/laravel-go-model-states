# Laravel Go Model States v1.2.0

This release moves the native adapter to go.laravel.com v0.3.0. The core public API and storage schema are unchanged. Projects remaining on framework v0.2.0 should pin the adapter at v1.1.0.

## Installation

```sh
go get github.com/abdulsalamalkhatib96/laravel-go-model-states@v1.2.0
go get github.com/abdulsalamalkhatib96/laravel-go-model-states/laravel@v1.2.0
```

The optional MongoDB adapter is independently versioned as v0.1.0-beta.1:

```sh
go get github.com/abdulsalamalkhatib96/laravel-go-model-states/mongostore@v0.1.0-beta.1
```

The core and Laravel adapter share the new revision. The optional MongoDB module retains its earlier independent tag. The MongoDB adapter remains beta and requires MongoDB replica-set transactions; it does not offer nested savepoints or automatic handler retries. It includes CAS, history, receipts and a durable at-least-once outbox. Core and SQL users do not need the MongoDB driver.

Release gates include core Go compatibility, race tests, vet, SQLite/PostgreSQL/MySQL, native Laravel integration, MongoDB 7/8 replica-set tests and vulnerability checks. This release is not an independent security audit or financial production certification.
