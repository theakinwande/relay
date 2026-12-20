# Relay

**Relay** is a distributed job processing platform built with Go. It is
designed to let applications submit asynchronous work, distribute
execution across independent workers, recover from failures, and monitor
job lifecycles.

> Current status: **Phase 2 --- reliable dispatch and worker execution.**
> The API persists jobs and outbox events transactionally in PostgreSQL.
> A publisher loop sends outbox events to Redis Streams, and a separate
> worker process consumes them, records attempts, and executes registered
> task handlers. Retry backoff, scheduling, authentication, and the Go SDK
> are later phases.

## Project goals

-   Provide a simple REST API for submitting and inspecting jobs.
-   Offer a Go SDK as the first developer integration.
-   Execute jobs through independently deployable worker processes.
-   Support retries, scheduling, idempotency, and failure recovery.
-   Make queue and worker behaviour observable.

## Architecture decisions

  -----------------------------------------------------------------------
  Area                                Decision
  ----------------------------------- -----------------------------------
  Application architecture            Modular monolith with independently
                                      deployable processes

  Language                            Go

  HTTP router                         Chi

  Database                            PostgreSQL

  Database driver                     pgx

  Queue transport                     Redis Streams

  First SDK                           Go SDK

  External integration                REST API

  Local infrastructure                Docker Compose

  Dashboard                           Next.js / TypeScript (later phase)
  -----------------------------------------------------------------------

See [Architecture](docs/ARCHITECTURE.md) for boundaries and reliability
decisions.

## Repository layout

``` text
.
├── cmd/
│   ├── api/             # HTTP API process
│   └── worker/          # Worker and outbox publisher process
├── internal/
│   ├── config/
│   ├── database/
│   ├── http/
│   ├── jobs/
│   ├── outbox/
│   ├── queue/
│   └── worker/
├── migrations/
├── docs/
├── Dockerfile
├── docker-compose.yml
├── Makefile
└── go.mod
```

## Requirements

-   Go 1.26 or later
-   Docker Engine
-   Docker Compose v2
-   Git
-   `goose` CLI for migrations

Install Goose:

``` bash
go install github.com/pressly/goose/v3/cmd/goose@latest
```

## Local setup

1.  Clone the repository and enter the project directory.

    ``` bash
    git clone https://github.com/theakinwande/relay.git
    cd relay
    ```

2.  Create your local environment file.

    ``` bash
    cp .env.example .env
    ```

3.  Start PostgreSQL and Redis.

    ``` bash
    docker compose up -d
    docker compose ps
    ```

4.  Download dependencies.

    ``` bash
    go mod tidy
    ```

5.  Export the database URL for the migration command.

    ``` bash
    export DATABASE_URL='postgres://relay:relay_dev_password@localhost:5432/relay?sslmode=disable'
    ```

6.  Apply migrations.

    ``` bash
    make migrate-up
    ```

7.  Start the API and worker in separate terminals.

    ``` bash
    make run
    make run-worker
    ```

The API listens on `http://localhost:8080` by default. The worker process
also runs the transactional outbox publisher and registers a built-in
`noop` task handler for local verification. Real task handlers are
registered in `cmd/worker`.

## API quick start

### Health check

``` bash
curl -i http://localhost:8080/healthz
```

### Readiness check

``` bash
curl -i http://localhost:8080/readyz
```

### Submit a job

``` bash
curl -i -X POST http://localhost:8080/v1/jobs \
  -H 'Content-Type: application/json' \
  -d '{
    "queue": "emails",
    "task_name": "noop",
    "payload": {
      "email": "developer@example.com",
      "name": "Developer"
    },
    "priority": 5,
    "max_attempts": 3
  }'
```

With the worker running, the job is published from the outbox, executed,
and moved to `completed`. Copy the returned `id`, then retrieve the job:

``` bash
curl -i http://localhost:8080/v1/jobs/JOB_UUID
```

See [API Reference](docs/API.md) for current endpoints and validation
behaviour.

## Common commands

``` bash
make infra-up       # Start PostgreSQL and Redis
make infra-down     # Stop infrastructure
make run            # Run the API
make run-worker     # Run the worker and outbox publisher
make build          # Build the API binary
make build-worker   # Build the worker binary
make test           # Run tests with the race detector
make vet            # Run go vet
make migrate-up     # Apply database migrations
make migrate-down   # Roll back the latest migration
make fmt            # Format Go code
make tidy           # Tidy Go dependencies
```

## Current implementation status

-   [x] Go module and initial project structure
-   [x] Local PostgreSQL and Redis services
-   [x] Initial PostgreSQL schema
-   [x] Configuration loading
-   [x] PostgreSQL connection pool
-   [x] Job submission endpoint
-   [x] Job retrieval endpoint
-   [x] Health and readiness endpoints
-   [x] Strict startup configuration validation
-   [x] Structured logging and request IDs
-   [x] Unit tests for config, validation, and HTTP handlers
-   [x] Transactional outbox and publisher
-   [x] Redis Streams producer and consumer groups
-   [x] Worker process, task-handler registry, and bounded worker pool
-   [x] Durable attempt records and acknowledgement after outcome persistence
-   [x] Pending-message recovery, worker heartbeats, and graceful shutdown
-   [x] Integration tests for PostgreSQL repository, outbox publisher, Redis queue, and multiple workers (require `RELAY_TEST_DATABASE_URL` and `RELAY_TEST_REDIS_ADDR`)
-   [ ] Authentication and API keys
-   [ ] Job listing and pagination
-   [ ] Request idempotency implementation
-   [ ] Exponential retry backoff and dead-letter policies
-   [ ] Scheduling and recurring jobs
-   [ ] Go SDK
-   [ ] Dashboard and metrics

## Development notes

This is an actively developed project. The current API and worker are a
functional foundation, not a production-ready hosted service. Do not
expose the local development credentials or deploy the current processes
publicly without adding authentication, operational safeguards, metrics,
and production secrets management.

Read [Development Guide](docs/DEVELOPMENT.md) before contributing and
[Roadmap](docs/ROADMAP.md) for the planned implementation sequence.

## License

A license has not yet been selected. Add a `LICENSE` file before
publishing the repository for reuse.
