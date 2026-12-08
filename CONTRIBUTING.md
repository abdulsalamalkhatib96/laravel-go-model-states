# Contributing

Use Go 1.27 for the complete repository; the root module deliberately supports
Go 1.23. Native Laravel and integration dependencies live in separate modules.

```bash
go test -race ./...
go vet ./...
cd laravel && go test -race ./... && go vet ./...
cd ../integration && go test -race ./... && go vet ./...
```

The integration suite always runs real SQLite tests. To run the complete
database contract, set `MODEL_STATES_POSTGRES_DSN` and
`MODEL_STATES_MYSQL_DSN` to disposable test databases and set
`MODEL_STATES_REQUIRE_DATABASES=1`. Tests create and drop uniquely named tables
in those databases. GitHub CI supplies PostgreSQL 17 and MySQL 8.4 services.

Run `go run golang.org/x/vuln/cmd/govulncheck@v1.10.0 ./...` in each module
before releasing. Format all Go files with `gofmt`. Add a regression test for
transaction, scope, concurrency, and public-contract changes. Keep callbacks
free of external effects before commit. Avoid speculative statechart features.

The release workflow runs only on `main` pushes and publishes the version in
`VERSION` after **all** verification jobs pass. It creates both `vX.Y.Z` and
`laravel/vX.Y.Z` at the tested commit and never moves an existing tag. Change
`VERSION`, the native module requirement and release notes together.
