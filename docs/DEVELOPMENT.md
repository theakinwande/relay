# Development Guide

## Prerequisites

Install:

-   Go 1.26 or later.
-   Docker Engine and Docker Compose v2.
-   Git.
-   Goose CLI.

``` bash
go install github.com/pressly/goose/v3/cmd/goose@latest
```

## First-time setup

``` bash
git clone https://github.com/theakinwande/relay.git
cd relay

cp .env.example .env

docker compose up -d

go mod tidy
```

Export the connection string used by Goose:

``` bash
export DATABASE_URL='postgres://relay:relay_dev_password@localhost:5432/relay?sslmode=disable'
```

Apply migrations and start the API and worker in separate terminals:

``` bash
make migrate-up
make run
make run-worker
```

The worker process runs both the outbox publisher and the stream
consumer. It currently registers a built-in `noop` task handler for local
verification; register application handlers in `cmd/worker/main.go`.

## Configuration

The local `.env` file is loaded when `APP_ENV` is unset or `development`.
Environment variables supplied by the process environment take precedence.

  -----------------------------------------------------------------------
  Variable                Default                 Description
  ----------------------- ----------------------- -----------------------
  `APP_ENV`               `development`           Runtime environment

  `APP_PORT`              `8080`                  HTTP listen port

  `DATABASE_URL`          None                    PostgreSQL connection
                                                  URL

  `REDIS_ADDR`            `localhost:6379`        Redis address used by the
                                                  outbox publisher, queue
                                                  client, and worker
                                                  heartbeats

  `REDIS_PASSWORD`        Empty                   Redis password

  `REDIS_DB`              `0`                     Redis logical database

  `SHUTDOWN_TIMEOUT`      `10s`                   Graceful shutdown timeout
                                                  for API and worker

  `WORKER_CONCURRENCY`    `4`                     Maximum concurrent task
                                                  handlers per worker

  `WORKER_HANDLER_TIMEOUT` `30s`                  Maximum duration of a
                                                  single task handler

  `WORKER_VISIBILITY_TIMEOUT` `60s`               Lease and pending-message
                                                  reclaim timeout; must be
                                                  greater than
                                                  `WORKER_HANDLER_TIMEOUT`

  `WORKER_HEARTBEAT_INTERVAL` `10s`               Worker heartbeat refresh
                                                  interval; keys expire
                                                  after three intervals

  `OUTBOX_POLL_INTERVAL`  `500ms`                 Outbox publisher polling
                                                  interval
  -----------------------------------------------------------------------

Never commit `.env`. The credentials in `.env.example` and Compose are
for local development only.

## Useful commands

``` bash
make infra-up
make infra-down
make run
make run-worker
make build
make build-worker
make test
make vet
make fmt
make tidy
make migrate-up
make migrate-down
```

For migrations, ensure `DATABASE_URL` is exported in the same shell.

## Testing

Run all tests:

``` bash
go test ./...
```

Run with the race detector:

``` bash
go test -race ./...
```

Run with coverage:

``` bash
go test -cover ./...
```

Integration tests should use an isolated test database. Do not run
destructive test cleanup against a development or production database.
PostgreSQL and Redis integration tests run when `RELAY_TEST_DATABASE_URL`
and/or `RELAY_TEST_REDIS_ADDR` are set:

``` bash
RELAY_TEST_DATABASE_URL='postgres://relay:relay_dev_password@localhost:5432/relay?sslmode=disable' \
RELAY_TEST_REDIS_ADDR='localhost:6379' \
go test -race ./...
```

The repository and outbox tests require PostgreSQL; the queue client test
requires Redis; the multiple-worker integration test requires both. Apply
migrations before running the database-backed tests.

## Database inspection

``` bash
docker exec -it relay-postgres psql -U relay -d relay
```

Useful SQL:

``` sql
SELECT id, name, created_at
FROM queues
ORDER BY created_at DESC;

SELECT id, task_name, status, priority, created_at
FROM jobs
ORDER BY created_at DESC;

SELECT *
FROM job_attempts
ORDER BY created_at DESC;

SELECT id, job_id, event_type, published_at, created_at
FROM outbox_events
ORDER BY id DESC;
```

## Code conventions

-   Keep process entry points in `cmd/`.
-   Keep application implementation in `internal/`.
-   Keep HTTP handlers thin; business rules belong in services.
-   Keep SQL and persistence details in repositories or generated query
    packages.
-   Register task handlers in `internal/worker.Registry` before starting a
    worker; handlers must tolerate at-least-once execution.
-   Pass `context.Context` to operations that may block.
-   Do not use unbounded goroutine creation.
-   Return errors with enough context for diagnosis; do not expose
    internal errors to API clients.
-   Add tests for validation, state transitions, persistence, and
    failure paths.
-   Update docs when API contracts or architecture decisions change.

## Before opening a pull request

``` bash
gofmt -w .
go mod tidy
go vet ./...
go test -race ./...
```

Also verify migrations against a clean database and check that no
secrets or local environment files are staged.
