# Relay

**Relay** is a distributed job processing platform built with Go. It is
designed to let applications submit asynchronous work, distribute
execution across independent workers, recover from failures, and monitor
job lifecycles.

> Current status: **Phase 4 --- Go SDK, API authentication, and OpenAPI (in progress).**
> The API persists jobs and outbox events transactionally in PostgreSQL.
> A publisher loop sends outbox events to Redis Streams, and a separate
> worker process consumes them, records attempts, and executes registered
> task handlers. Implemented Phase 3 controls include bounded exponential
> retry backoff with configurable jitter, delayed jobs, dead-letter
> (`dead`) state with attempt history inspection, idempotency-key
> submission, job listing/filtering with pagination, safe job cancellation,
> PostgreSQL-based reconciliation/redispatch of stranded pending jobs,
> queue-level configuration and concurrency limits, and retention cleanup.
> The Go SDK (`sdk/`), Bearer API-key authentication with project
> isolation, key rotation/revocation, and the OpenAPI 3.1 specification
> (`docs/openapi.yaml`) are implemented, including Redis-backed rate
> limiting (429 + `Retry-After`) and PostgreSQL-enforced project quotas
> for active jobs, queues, and API keys. Phase 4 is complete.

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

Inspect attempt failures or the dead-letter detail:

``` bash
curl -i http://localhost:8080/v1/jobs/JOB_UUID/attempts
curl -i 'http://localhost:8080/v1/jobs?queue=emails&status=dead&limit=20&offset=0'
```

Submit a delayed job with a client idempotency key:

``` bash
curl -i -X POST http://localhost:8080/v1/jobs \
  -H 'Content-Type: application/json' \
  -d '{
    "queue": "emails",
    "task_name": "noop",
    "payload": {"email": "developer@example.com"},
    "scheduled_at": "2026-12-20T12:00:00Z",
    "idempotency_key": "welcome-email-123"
  }'
```

Repeating the same request with the same idempotency key returns the
existing job (`200 OK`) instead of creating a duplicate. Reusing the key
with different job fields returns `409 Conflict`.

See [API Reference](docs/API.md) for current endpoints and validation
behaviour, and [OpenAPI](docs/openapi.yaml) for the machine-readable
contract.

## Authentication and API keys

All `/v1` endpoints require a project API key:
`Authorization: Bearer rl_live_...`. Provisioning is guarded by a
server-side bootstrap token (`RELAY_BOOTSTRAP_TOKEN`, minimum 16
characters; admin routes return 404 while it is unset):

``` bash
# Create a project (bootstrap token only)
curl -i -X POST http://localhost:8080/v1/admin/projects \
  -H "Authorization: Bearer $RELAY_BOOTSTRAP_TOKEN" \
  -d '{"name":"acme"}'

# Create its first API key (returned once; only a hash is stored)
curl -i -X POST http://localhost:8080/v1/admin/projects/PROJECT_ID/api-keys \
  -H "Authorization: Bearer $RELAY_BOOTSTRAP_TOKEN" \
  -d '{"name":"primary"}'
```

Projects can then manage their own keys (`POST/GET /v1/auth/api-keys`,
`.../revoke`, `.../rotate`). Jobs and queues are project-scoped:
another project's resources return `404`.

## Go SDK

``` bash
go get github.com/theakinwande/relay/sdk
```

``` go
client, err := relayclient.NewClient(relayclient.Config{
    BaseURL: "http://localhost:8080",
    APIKey:  os.Getenv("RELAY_API_KEY"),
})
job, _, err := client.SubmitJob(ctx, relayclient.SubmitJobRequest{
    Queue: "emails", TaskName: "send_welcome",
    Payload: json.RawMessage(`{"email":"dev@example.com"}`),
})
```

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
-   [x] Exponential retry backoff and delayed jobs
-   [x] Dead-letter (`dead`) state with durable failure history
-   [x] Idempotency-key support for job submission
-   [x] Job listing, filtering, and pagination
-   [x] Job attempt inspection endpoint
-   [x] Job cancellation
-   [x] Queue configuration and concurrency limits
-   [x] Retention and cleanup policies
-   [x] Redis reconciliation and redispatch of stranded pending jobs
-   [x] Configurable retry jitter
-   [x] Authentication and API keys (Bearer, hashed storage, rotation/revocation)
-   [x] Go SDK and OpenAPI specification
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
