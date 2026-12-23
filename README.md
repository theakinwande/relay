# Relay

**Relay** is a distributed job processing platform built with Go. It is
designed to let applications submit asynchronous work, distribute
execution across independent workers, recover from failures, and monitor
job lifecycles.

> Current status: **Phase 5 --- Scheduling and observability (complete),
> with production deployment and security hardening (Stage D) documented
> and tested.**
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
> isolation, key rotation/revocation, Redis-backed rate limiting, and
> PostgreSQL-enforced project quotas are implemented, along with the
> OpenAPI 3.1 specification (`docs/openapi.yaml`). Phase 5 adds a
> standalone scheduler process for UTC cron recurring jobs with
> duplicate-safe occurrences, Prometheus metrics on separate internal
> loopback listeners, and request correlation IDs propagated from the API
> through the outbox, Redis Streams, and worker logs. Stage D adds strict
> production configuration validation (secret-safe errors), PostgreSQL TLS
> verification requirements, Redis TLS with authentication, trusted-proxy
> client-IP handling, bounded HTTP/metrics timeouts, multi-target non-root
> container images, hardened production Compose example, and the
> [Deployment and Security Runbook](docs/DEPLOYMENT.md).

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
│   ├── relay-backup/    # One-shot backup, verify, and restore command
│   ├── scheduler/       # Recurring-job scheduler process
│   └── worker/          # Worker and outbox publisher process
├── internal/
│   ├── auth/
│   ├── backup/          # PostgreSQL backup, verification, and restore
│   ├── config/
│   ├── database/
│   ├── http/
│   ├── jobs/
│   ├── observability/   # Prometheus metrics and internal listener
│   ├── outbox/
│   ├── queue/
│   ├── schedule/        # Cron parsing, schedule repository, scheduler loop
│   └── worker/
├── migrations/
├── docs/
├── Dockerfile
├── docker-compose.yml
├── Makefile
└── go.mod
```

## Requirements

-   Go 1.26.12 or later (latest 1.26 patch)
-   Docker Engine
-   Docker Compose v2
-   Git
-   `goose` CLI for migrations

Install Goose:

``` bash
go install github.com/pressly/goose/v3/cmd/goose@v3.30.2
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

7.  Start the API, worker, and scheduler in separate terminals.

    ``` bash
    make run
    make run-worker
    make run-scheduler
    ```

The API listens on `http://localhost:8080` by default. The worker process
also runs the transactional outbox publisher and registers a built-in
`noop` task handler for local verification. Real task handlers are
registered in `cmd/worker`. The scheduler creates jobs for due recurring
schedules through the same outbox and Redis Streams pipeline. Prometheus
metrics are exposed on loopback-only listeners by default:
`127.0.0.1:9090` (API), `127.0.0.1:9091` (worker), and
`127.0.0.1:9092` (scheduler); set the corresponding `*_METRICS_ADDR`
variable to an empty string to disable a listener. The worker also trims
acknowledged Redis Stream history so transport memory stays bounded; see
`REDIS_STREAM_RETENTION_*` in `.env.example`.

## API quick start

### Health check

``` bash
curl -i http://localhost:8080/healthz
```

### Readiness check

``` bash
curl -i http://localhost:8080/readyz
```

### Provision a project and API key

Job and management endpoints require a project API key. Set
`RELAY_BOOTSTRAP_TOKEN` in the API environment (it is empty in
`.env.example`), start the API, then create a project and its first key as
shown in [Authentication and API keys](#authentication-and-api-keys).
Export the key returned once at creation:

``` bash
export RELAY_API_KEY='rl_live_...'
```

### Submit a job

``` bash
curl -i -X POST http://localhost:8080/v1/jobs \
  -H 'Content-Type: application/json' \
  -H "Authorization: Bearer $RELAY_API_KEY" \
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
curl -i http://localhost:8080/v1/jobs/JOB_UUID \
  -H "Authorization: Bearer $RELAY_API_KEY"
```

Inspect attempt failures or the dead-letter detail:

``` bash
curl -i http://localhost:8080/v1/jobs/JOB_UUID/attempts \
  -H "Authorization: Bearer $RELAY_API_KEY"
curl -i 'http://localhost:8080/v1/jobs?queue=emails&status=dead&limit=20&offset=0' \
  -H "Authorization: Bearer $RELAY_API_KEY"
```

Submit a delayed job with a client idempotency key and a correlation ID:

``` bash
curl -i -X POST http://localhost:8080/v1/jobs \
  -H 'Content-Type: application/json' \
  -H "Authorization: Bearer $RELAY_API_KEY" \
  -H 'X-Request-ID: req-welcome-123' \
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
with different job fields returns `409 Conflict`. The valid
`X-Request-ID` is echoed in the response, stored as the job's
`correlation_id`, and carried through outbox events, Redis Streams
messages, and worker logs.

Create a recurring UTC cron schedule:

``` bash
curl -i -X POST http://localhost:8080/v1/schedules \
  -H 'Content-Type: application/json' \
  -H "Authorization: Bearer $RELAY_API_KEY" \
  -d '{
    "cron": "0 12 * * *",
    "queue": "emails",
    "task_name": "noop",
    "payload": {"report": "daily"},
    "max_attempts": 3
  }'
```

Use `POST /v1/schedules/{id}/pause`, `POST /v1/schedules/{id}/resume`, or
`DELETE /v1/schedules/{id}` to manage it. Cron expressions are evaluated
in UTC only (`TZ=`/`CRON_TZ=` prefixes are rejected). Creating schedules
is subject to `QUOTA_MAX_SCHEDULES` (0 = unlimited; a positive per-project
`max_schedules` overrides it);
occurrence history is removed when its generated job expires or the
schedule is deleted.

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
make infra-up           # Start PostgreSQL and Redis
make infra-down         # Stop infrastructure
make check-go           # Verify the Go toolchain is >= 1.26.12
make run                # Run the API
make run-worker         # Run the worker and outbox publisher
make run-scheduler      # Run the recurring-job scheduler
make build              # Build the API binary
make build-worker       # Build the worker binary
make build-scheduler    # Build the scheduler binary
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
-   [x] Scheduler process and UTC cron-based recurring jobs
-   [x] Duplicate-safe scheduled occurrences through atomic job/outbox creation
-   [x] Prometheus metrics with bounded labels on internal listeners
-   [x] Request correlation IDs propagated through outbox, queue, and worker logs
-   [x] Execution latency, throughput, queue depth, and worker health metrics
-   [x] Project schedule quotas and occurrence cleanup with job retention
-   [x] Safe Redis Stream retention for acknowledged history
-   [x] PostgreSQL backup, manifest verification, and clean-target restore command (see [Backup and Recovery Runbook](docs/BACKUP_RECOVERY.md))
-   [x] Strict production configuration validation, secret-safe errors, and TLS requirements documentation
-   [x] Redis TLS certificate verification and username/password authentication
-   [x] Trusted-proxy client-IP handling with spoofing protection and tests
-   [x] Configurable HTTP timeouts, header/body limits, and graceful shutdown audit
-   [x] Multi-target non-root container images and hardened production Compose example
-   [x] Deployment and security runbook ([docs/DEPLOYMENT.md](docs/DEPLOYMENT.md))
-   [x] Supply-chain release engineering ([docs/RELEASE.md](docs/RELEASE.md)): digest-pinned reproducible images, non-publishing build/verify/Trivy scan/keyless-signing workflow configuration, independent signed-release consumer verifier, and negative tests (locally verified; superseded `v0.1.0-rc.1` failed preflight; `v0.1.0-rc.2` hosted signing and registry publish pending)
-   [ ] Dashboard (Phase 6)

## Development notes

This is an actively developed project. Local development defaults (Compose
credentials, `sslmode=disable`, plain Redis) are for local use only. The
application enforces strict production configuration validation, requires
verified PostgreSQL TLS and Redis TLS with authentication in
`APP_ENV=production`/`staging`, supports trusted-proxy client-IP handling,
and ships non-root hardened images plus a production Compose example. A
reverse proxy still terminates client TLS; Relay does not serve public HTTPS
itself and does not bundle a reverse proxy. Prometheus metrics listeners bind
to loopback by default and must remain on an internal network; a metrics
listener that cannot bind its address fails process startup. Cron schedules
are UTC-only and coalesce missed intervals rather than backfilling them. See
the [Deployment and Security Runbook](docs/DEPLOYMENT.md) before deploying.

Read [Development Guide](docs/DEVELOPMENT.md) before contributing,
[Deployment and Security](docs/DEPLOYMENT.md) for production topology,
TLS/secrets, container hardening, trusted proxies, health checks, rollback,
and deployment procedures, [Release Engineering](docs/RELEASE.md) for version
metadata, reproducible builds, supply-chain signing/verification, and the
release checklist, and [Roadmap](docs/ROADMAP.md) for the planned
implementation sequence. For PostgreSQL backup, verification, clean-target
restore, Redis recovery, and disaster-recovery procedures, see
[Backup and Recovery](docs/BACKUP_RECOVERY.md). The implemented backup
workflow is daily backup-only (custom-format `pg_dump` plus manifest and
checksum); it is not point-in-time recovery. GitHub
Actions runs `.github/workflows/ci.yml` on pull requests and pushes to
`main`: formatting, `go vet`, build, unit tests, PostgreSQL/Redis
integration tests, race detection, migrations from an empty database, and a
`govulncheck` scan. See the Development Guide for the equivalent local
commands.

## License

Relay is licensed under the Apache License, Version 2.0. See
[LICENSE](LICENSE) for the full text and [NOTICE](NOTICE) for the copyright
notice.

Copyright 2026 Akinwande Oyewusi.

Third-party dependencies, base images, and PostgreSQL client tools retain
their own licenses; Relay's license does not relicense them.
