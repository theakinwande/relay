# Development Guide

## Prerequisites

Install:

-   Go 1.26.12 or later (latest 1.26 patch).
-   Docker Engine and Docker Compose v2.
-   Git.
-   Goose CLI.
-   PostgreSQL client tools (`pg_dump` and `pg_restore`) matching the
    server major version for backup and restore tests.

``` bash
go install github.com/pressly/goose/v3/cmd/goose@v3.30.2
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

Apply migrations and start the API, worker, and scheduler in separate
terminals:

``` bash
make migrate-up
make run
make run-worker
make run-scheduler
```

The worker process runs both the outbox publisher and the stream
consumer. It currently registers a built-in `noop` task handler for local
verification; register application handlers in `cmd/worker/main.go`.

## Configuration

The local `.env` file is loaded when `APP_ENV` is unset or `development`.
Environment variables supplied by the process environment take precedence.
`APP_ENV=production` and `staging` disable `.env` loading and enforce strict
validation: verified PostgreSQL TLS (`sslmode=verify-ca`/`verify-full`),
Redis TLS and password authentication, non-wildcard metrics listeners, and
valid trusted-proxy CIDRs. Local development defaults remain in
`.env.example`; see [Deployment and Security](DEPLOYMENT.md) for TLS,
secrets, trusted proxies, container hardening, health checks, and deployment
procedures.

The supported toolchain is **Go 1.26.12** (latest 1.26 patch). `go.mod`
declares only the language minimum (`go 1.26.0`), deliberately without a
`toolchain` directive so builds do not download a toolchain implicitly.
`make check-go` (also a prerequisite of the Make build/test targets) and CI
run `scripts/check-go-version.sh`, which fails with both the required and
detected versions when an older patch is active.

  -----------------------------------------------------------------------
  Variable                Default                 Description
  ----------------------- ----------------------- -----------------------
  `APP_ENV`               `development`           Runtime environment

  `APP_PORT`              `8080`                  HTTP listen port

  `DATABASE_URL`          None                    PostgreSQL connection
                                                  URL; production/staging
                                                  require `sslmode=verify-ca`
                                                  or `verify-full` (with
                                                  `sslrootcert`/client cert
                                                  paths as needed)

  `REDIS_ADDR`            `localhost:6379`        Redis address used by the
                                                  outbox publisher, queue
                                                  client, and worker
                                                  heartbeats (host:port)

  `REDIS_USERNAME`        Empty                   Optional Redis ACL username

  `REDIS_PASSWORD`        Empty                   Redis password/ACL secret;
                                                  required in production and
                                                  staging; never logged

  `REDIS_DB`              `0`                     Redis logical database

  `REDIS_TLS_ENABLED`     `false`                 Enable verified Redis TLS
                                                  (TLS 1.2+); must be true in
                                                  production and staging

  `REDIS_TLS_CA_FILE`     Empty                   Optional private CA bundle for
                                                  Redis certificate verification

  `REDIS_TLS_CERT_FILE`   Empty                   Optional Redis client
                                                  certificate (requires key)

  `REDIS_TLS_KEY_FILE`    Empty                   Optional Redis client key
                                                  (requires certificate)

  `REDIS_TLS_SERVER_NAME` Empty                   Optional TLS server name
                                                  override for Redis

  `TRUSTED_PROXIES`       Empty                   Comma-separated proxy
                                                  IPs/CIDRs trusted for
                                                  `X-Forwarded-For`/`X-Real-IP`;
                                                  empty trusts no proxy

  `HTTP_READ_HEADER_TIMEOUT` `5s`                  API read-header timeout

  `HTTP_READ_TIMEOUT`     `15s`                   API request read timeout

  `HTTP_WRITE_TIMEOUT`    `15s`                   API response write timeout

  `HTTP_IDLE_TIMEOUT`     `60s`                   API keep-alive idle timeout

  `HTTP_MAX_HEADER_BYTES` `1048576`               API max request header size
                                                  (4 KiB--1 MiB)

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

  `WORKER_RECOVERY_INTERVAL` `5s`                 Interval for reclaiming stale
                                                  queue messages and recovering
                                                  stale `processing` jobs

  `WORKER_RETRY_BASE_DELAY` `1s`                  Exponential retry backoff base
                                                  delay after a failed attempt

  `WORKER_RETRY_MAX_DELAY` `5m`                   Maximum retry backoff delay;
                                                  must be greater than or equal
                                                  to `WORKER_RETRY_BASE_DELAY`

  `WORKER_RETRY_JITTER`   `0.2`                   Retry jitter fraction
                                                  (0--1); delays stay within
                                                  base/max bounds

  `RECONCILE_INTERVAL`    `30s`                   Interval for reconciling
                                                  stranded pending jobs

  `RECONCILE_STALE_AFTER` `5m`                    Age after which a pending
                                                  job with no unpublished
                                                  dispatch event is redispatched;
                                                  must exceed visibility timeout

  `RECONCILE_BATCH_SIZE`  `100`                   Max stranded jobs redispatched
                                                  per reconciliation pass

  `RETENTION_COMPLETED`   `168h`                  Retention for completed jobs
                                                  (0s disables cleanup)

  `RETENTION_FAILED`      `720h`                  Retention for failed jobs

  `RETENTION_DEAD`        `720h`                  Retention for dead jobs

  `RETENTION_CANCELED`    `168h`                  Retention for canceled jobs

  `CLEANUP_INTERVAL`      `1h`                    Background cleanup interval

  `CLEANUP_BATCH_SIZE`    `100`                   Max jobs deleted per cleanup pass

  `RATE_LIMIT_REQUESTS_PER_WINDOW` `600`           Requests per project/IP
                                                  per window (0 disables)

  `RATE_LIMIT_WINDOW`     `1m`                    Fixed rate-limit window

  `QUOTA_MAX_ACTIVE_JOBS` `0`                     Global default max active
                                                  (pending+scheduled+processing)
                                                  jobs per project; 0 = unlimited;
                                                  per-project column overrides

  `QUOTA_MAX_QUEUES`      `0`                     Global default max queues
                                                  per project; 0 = unlimited

  `QUOTA_MAX_API_KEYS`    `0`                     Global default max active
                                                  API keys per project; 0 = unlimited;
                                                  per-project column overrides

  `QUOTA_MAX_SCHEDULES`   `0`                     Global default max schedules
                                                  per project; 0 = unlimited;
                                                  a positive per-project
                                                  `max_schedules` overrides
                                                  the default (NULL inherits;
                                                  zero-as-unlimited applies
                                                  only to the global default)

  `RELAY_BOOTSTRAP_TOKEN` Empty                   Bootstrap secret for
                                                  admin provisioning
                                                  endpoints; minimum 16
                                                  chars when set, admin
                                                  routes return 404 while
                                                  unset. Never log it.

  `OUTBOX_POLL_INTERVAL`  `500ms`                 Outbox publisher polling
                                                  interval; also promotes due
                                                  scheduled jobs and retries

  `SCHEDULER_POLL_INTERVAL` `5s`                  Interval at which the
                                                  scheduler process claims due
                                                  schedules and creates
                                                  occurrences/jobs/outbox events

  `METRICS_ADDR`          `127.0.0.1:9090`        API Prometheus metrics
                                                  listener (host:port); empty
                                                  disables

  `WORKER_METRICS_ADDR`   `127.0.0.1:9091`        Worker Prometheus metrics
                                                  listener; empty disables

  `SCHEDULER_METRICS_ADDR` `127.0.0.1:9092`       Scheduler Prometheus metrics
                                                  listener; empty disables

  `REDIS_STREAM_RETENTION_ENABLED` `true`        Trim acknowledged Redis
                                                  Stream history in the worker;
                                                  false disables trimming
                                                  without affecting delivery

  `REDIS_STREAM_RETENTION_INTERVAL` `5m`          Retention pass interval;
                                                  also the coordination-lock
                                                  TTL across worker replicas

  `REDIS_STREAM_RETENTION_MIN_AGE` `1h`           Minimum age of acknowledged
                                                  entries before trimming;
                                                  0 allows immediate trimming

  `REDIS_STREAM_RETENTION_MAX_BATCH_SIZE` `1000` Maximum entries deleted by
                                                  one retention pass
  -----------------------------------------------------------------------

Never commit `.env`. The credentials in `.env.example` and Compose are
for local development only.

## Useful commands

``` bash
make check-go
make infra-up
make infra-down
make run
make run-worker
make run-scheduler
make build
make build-worker
make build-scheduler
make build-backup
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
Create a disposable database (for example `relay_test`), apply migrations to
it, and point the test variables at it. PostgreSQL and Redis integration
tests run when `RELAY_TEST_DATABASE_URL` and/or `RELAY_TEST_REDIS_ADDR` are
set:

``` bash
docker compose exec postgres createdb -U relay relay_test
DATABASE_URL='postgres://relay:relay_dev_password@localhost:5432/relay_test?sslmode=disable' \
  make migrate-up
RELAY_TEST_DATABASE_URL='postgres://relay:relay_dev_password@localhost:5432/relay_test?sslmode=disable' \
RELAY_TEST_REDIS_ADDR='localhost:6379' \
go test -race ./...
```

The repository and outbox tests require PostgreSQL; the queue client and
stream-retention tests require Redis; the worker integration tests require
both. Apply migrations before running the database-backed tests. Use
disposable infrastructure for integration tests, never a shared development
database or Redis instance.

Integration tests cover idempotent and concurrent submission,
scheduled/retry promotion, exponential backoff scheduling, stale lease
and stuck-job recovery, duplicate delivery protection, dead-letter
attempt history, retry exhaustion, schedule CRUD and project isolation,
concurrent multi-scheduler claiming with exactly one occurrence/job/outbox
event per firing, duplicate occurrence skips, crash-safe rollback and
retry, quota failure isolation and rotation between schedules,
missed-interval coalescing, high-volume bounded scheduler batches,
schedule-quota concurrency and per-project overrides, occurrence cleanup
with expired jobs, cleanup/retention robustness under shared-database
parallel tests, and correlation IDs through PostgreSQL, outbox, Redis
Streams, and worker execution/logging. PostgreSQL backup integration tests
create disposable databases, populate a representative fixture, and exercise
backup, verification, restore into a separate empty database, integrity and
schema comparisons, failure paths, and restored pending-job flow through
outbox, Redis Streams, and a worker; they require `pg_dump` and `pg_restore`
matching the server major version (and Redis for the recovery test). Unit
tests cover retry policy
calculation, permanent error propagation, Redis read interruption
handling, worker recovery ticks, cron parsing, UTC-only validation and
timezone-prefix rejection, deterministic schedule keys, HTTP schedule
validation, auth and quota error mapping, OpenAPI route/schema contract
checks, SDK methods, stable request IDs and 429/quota retry behaviour,
config defaults and validation, metrics bind failures, independent
per-process registries, scrape gauges, and bounded-label Prometheus
metrics.

Apply migrations through 00010 (`00007` correlation ID, `00008` schedules,
`00009` schedule attempt tracking, `00010` project schedule quota) before
running database-backed tests. The test suite expects the database to be
at the latest migration.

## Continuous integration

`.github/workflows/ci.yml` runs on pull requests targeting `main`, pushes to
`main`, and manual `workflow_dispatch`. It requests only `contents: read`,
pins action versions, and pins `goose` v3.30.2 and `govulncheck` v1.11.0.
CI pins Go 1.26.12, matching the Docker builder digest, so local, CI, and
release binaries use one reproducible toolchain with current Go
standard-library security fixes.

The workflow has six jobs:

-   **Format, vet, and build** — fails if `gofmt -l cmd internal sdk`
  lists a file, or if `go vet ./...` or `go build ./...` fails.
-   **Unit tests** — runs `go test -count=1 ./...` with no database or
  Redis environment variables, so integration tests self-skip.
-   **Integration tests** — starts isolated `postgres:16-alpine` and
  `redis:7-alpine` service containers with health checks, installs goose
  and `postgresql-client-16`, prepends the package's
  `/usr/lib/postgresql/16/bin` directory to `GITHUB_PATH`, and asserts that
  `pg_dump` and `pg_restore` resolve there and report PostgreSQL major version
  16 before applying all migrations and running
  `go test -count=1 -v ./...` with `RELAY_TEST_DATABASE_URL` and
  `RELAY_TEST_REDIS_ADDR`. It inspects the verbose log and fails if any
  test reported `--- SKIP` or if required PostgreSQL, Redis, backup/restore,
  and restored-job recovery tests did not report `--- PASS`, proving
  integration tests ran without re-executing them.
-   **Race detector** — uses the same services, client tools, and migrations
  and runs `go test -race -count=1 -v ./...`, then applies the same log
  assertions for skips and required passing tests.
-   **Migrations from an empty database** — rejects malformed, duplicate,
  or misordered migration version prefixes, applies every migration with
  goose to an empty database, fails if `goose status` reports `Pending`,
  rolls back with `down-to 0` and reapplies, and confirms the applied
  version matches the latest migration file.
-   **Go vulnerability check** — installs pinned `govulncheck` and runs
  `govulncheck ./...`. Exit code `0` passes, `3` fails the job with
  known reachable vulnerability findings, and any other exit code is
  reported as a tooling or network failure rather than a clean result.

CI service containers and credentials are ephemeral per run; no repository
secrets are required, so forked pull requests run the same checks. CI does
not deploy, publish artifacts, or use external services other than GitHub
Actions and the Go vulnerability database at `vuln.go.dev`.

To run the same checks locally, use a disposable PostgreSQL and Redis
instance and apply migrations first:

``` bash
gofmt -l cmd internal sdk
go vet ./...
go build ./...
# Unit-only run; integration tests self-skip while service env vars are unset.
go test -count=1 ./...

go install github.com/pressly/goose/v3/cmd/goose@v3.30.2
export DATABASE_URL='postgres://relay:relay_ci_password@127.0.0.1:5432/relay?sslmode=disable'
goose -dir migrations postgres "$DATABASE_URL" up

export RELAY_TEST_DATABASE_URL="$DATABASE_URL"
export RELAY_TEST_REDIS_ADDR='127.0.0.1:6379'
go test -count=1 ./...
go test -race -count=1 ./...

go install golang.org/x/vuln/cmd/govulncheck@v1.11.0
govulncheck ./...
```

What a failed CI run means:

-   Formatting failure: run `gofmt -w` on the reported files.
-   `go vet` or build failure: fix the static-analysis or compilation
  error.
-   Unit, integration, or race test failure: fix the failing test or
  production code. In CI, database or Redis tests cannot silently skip
  because the integration and race jobs assert `--- PASS` for required
  tests and reject any `--- SKIP` in the verbose test output; a skip there
  indicates broken service configuration or migrations.
-   Migration job failure: a migration failed to apply or roll back,
  version prefixes are duplicated, malformed, or out of order, pending
  migrations remain, or the applied version does not match the latest
  migration file.
-   Vulnerability job failure with exit code `3`: review the reported
  reachable vulnerabilities and upgrade the affected Go toolchain patch or
  module deliberately. Any other nonzero exit is a scanner or network
  failure, not a vulnerability finding.

`govulncheck` uses source mode and only reports vulnerabilities reachable
from Relay's code; it can miss vulnerabilities reached through reflection
or `unsafe`, it requires network access to `vuln.go.dev`, and it never
upgrades dependencies automatically. Run `go install
golang.org/x/vuln/cmd/govulncheck@v1.11.0` and `govulncheck ./...` with Go
1.26.12 or a newer 1.26 patch installed; older patches may report Go standard
library advisories already fixed upstream.

## Operational behaviour

-   `POST /v1/jobs` accepts optional `scheduled_at`, `idempotency_key`,
    and `X-Request-ID` correlation ID. Future timestamps create
    `scheduled` jobs; due jobs are promoted by the outbox publisher. A
    valid `X-Request-ID` is echoed, persisted as `correlation_id`, and
    propagated through outbox events, Redis messages, and worker logs.
-   Failed attempts with remaining attempts move to `scheduled` with
    exponential backoff (`base * 2^(attempt-1)`, capped at
    `WORKER_RETRY_MAX_DELAY`). Exhausted attempts, missing handlers, and
    handler panics move to `dead`.
-   Stale `processing` jobs are failed and retried or dead-lettered after
    the visibility timeout via database-backed recovery; pending Redis
    messages are also reclaimed with `XAUTOCLAIM`.
-   Use `GET /v1/jobs` and `GET /v1/jobs/{id}/attempts` to inspect
    queues, dead jobs, and persisted failure messages.
-   Duplicate delivery and lease-expiry re-execution are still possible.
    Handlers with external side effects must be idempotent.
-   If Redis loses a message after outbox publication, the publisher
    eventually redispatches the stranded `pending` job once its last
    dispatch is older than `RECONCILE_STALE_AFTER`.
-   Retry delays are jittered by `WORKER_RETRY_JITTER` and always clamped
    to the configured base/max bounds.
-   `POST /v1/jobs/{id}/cancel` cancels pending/scheduled jobs immediately
    and cooperatively cancels processing handlers via context. It cannot
    reverse external side effects already performed.
-   Queue configuration (`PUT /v1/queues/{name}`) can cap cross-worker
    concurrency, set a default `max_attempts`, and override retry delays.
-   Provision the first project and API key with the bootstrap token
    (see API docs), then use `Authorization: Bearer <api_key>` for all
    `/v1` calls. The Go SDK is `github.com/theakinwande/relay/sdk`.
-   Rate limiting is fixed-window in Redis (per IP pre-auth, per project
    post-auth) and fails open if Redis is unavailable. Forwarded client IP
    headers are honored only from `TRUSTED_PROXIES` networks; direct clients
    cannot spoof `X-Forwarded-For`/`X-Real-IP`, malformed headers fall back to
    the peer address, and IPv4/IPv6 addresses are canonicalized. Rate-limit errors
    return `429` with code `rate_limited`, `Retry-After`, and the
    `X-RateLimit-*` headers. Quotas (active jobs, queues, API keys,
    schedules) return `429` with code `quota_exceeded`; idempotent
    replays and key rotation work at quota boundaries. The Go SDK sends a
    stable `X-Request-ID` per logical call, retries `rate_limited`
    responses when retries are configured (honoring `Retry-After`,
    `MaxDelay`, and context cancellation), and never retries
    `quota_exceeded`. Job submissions are retried only with an
    idempotency key.
-   Background cleanup deletes only terminal jobs older than their
    retention period; it never deletes pending, scheduled, or processing
    jobs, retains their attempt history while the job is retained, and
    atomically removes `scheduled_occurrences` rows linked to deleted
    jobs. Deleting a schedule cascades its occurrence history.
-   `POST/GET /v1/schedules`, `GET/PUT/DELETE /v1/schedules/{id}`, and
    `POST /v1/schedules/{id}/pause|resume` manage UTC recurring schedules.
    Cron timezone prefixes (`TZ=`, `CRON_TZ=`) are rejected. The scheduler
    process polls due schedules using `FOR UPDATE SKIP LOCKED` and, in one
    transaction per schedule, atomically creates an occurrence, a normal
    job, and a dispatch outbox event through the existing pipeline. Missed
    intervals after downtime are coalesced (one occurrence per due
    schedule, then advance to the next future run); quota failures roll
    back only the affected schedule and retry on a later poll, rotating
    behind other due schedules via `last_attempt_at`. Multiple scheduler
    processes are safe. Schedule creation is subject to
    `QUOTA_MAX_SCHEDULES` (0 = unlimited, per-project override).
-   Metrics are exposed on loopback-only HTTP listeners by default:
    `http://127.0.0.1:9090/metrics` (API), `http://127.0.0.1:9091/metrics`
    (worker), and `http://127.0.0.1:9092/metrics` (scheduler). Set the
    matching `*_METRICS_ADDR` to an empty value to disable a listener; a
    bind failure fails process startup. Production/staging reject wildcard
    metrics binds. Each process has its own registry.
    Labels are bounded to normalized HTTP method, status class, and fixed
    metric names; never add job IDs, project IDs, queue/task names, or
    correlation IDs as labels. Scheduler metrics include bounded
    `relay_scheduler_ticks_total{outcome}` (`ok`/`error`) and the
    scrape-time `relay_scheduler_due_schedules` gauge.
-   API HTTP server timeouts and header limit are configured through
    `HTTP_READ_HEADER_TIMEOUT`, `HTTP_READ_TIMEOUT`, `HTTP_WRITE_TIMEOUT`,
    `HTTP_IDLE_TIMEOUT`, and `HTTP_MAX_HEADER_BYTES`; request bodies remain
    limited to 1 MiB. `GET /healthz` is a dependency-free liveness check and
    `GET /readyz` checks PostgreSQL with a bounded timeout (503 `NOT READY`
    on failure). Graceful shutdown uses `SHUTDOWN_TIMEOUT`; worker messages
    are acknowledged only after durable outcome persistence.
-   Production/staging startup validates PostgreSQL TLS verification mode,
    Redis TLS and password, metrics bind privacy, trusted-proxy syntax, and
    HTTP limits fail-fast; errors do not include secret values. Redis supports
    verified TLS (`REDIS_TLS_*`) plus ACL username/password auth. Container
    images are non-root and multi-target with a hardened production Compose
    example (`docker-compose.prod.yml`); see
    [Deployment and Security](DEPLOYMENT.md).
-   Redis Stream retention runs in the worker. It deletes an entry only when
    no existing consumer group can still need it (it is below every group's
    delivery position and is not pending in any group), it is older than
    `REDIS_STREAM_RETENTION_MIN_AGE`, and it is below the bounded batch
    limit. Entries below a group's last-delivered ID are either acknowledged
    or precede that group's starting position (a group created at the current
    stream ID); pending entries are protected by the oldest pending ID and
    undelivered entries sit above last-delivered ID, so neither is ever
    deleted. The required `relay-workers` group must exist, and the safe
    boundary is the minimum across all existing groups of last-delivered ID
    and oldest pending ID; a missing required group or unreadable group state
    skips trimming. Additional groups are protected while they exist but are
    not durable required groups; replay groups must start at the current
    stream ID. A short Redis lock limits
    trimming to one worker replica per interval, but the trim script is
    atomic and idempotent on its own. Retention failures are logged and
    retried on the next interval; they do not stop the worker. Metrics:
    `relay_redis_stream_retention_runs_total{outcome}`,
    `relay_redis_stream_retention_entries_removed_total`,
    `relay_redis_stream_retention_duration_seconds`,
    `relay_redis_stream_retention_last_success_timestamp_seconds`, and the
    scrape-time `relay_redis_stream_length` gauge.

## Database inspection

``` bash
docker exec -it relay-postgres psql -U relay -d relay
```

Backup, manifest verification, clean-target restore, Redis/outbox recovery,
and disaster-recovery procedures are documented in
[Backup and Recovery](BACKUP_RECOVERY.md). The standalone tool is built with
`make build-backup` and configured through environment variables; it is not
started by the API, worker, or scheduler. PostgreSQL is the durable source
of truth and Redis Streams is transport only.

Useful SQL:

``` sql
SELECT id, name, created_at
FROM queues
ORDER BY created_at DESC;

SELECT id, task_name, status, priority, attempts, max_attempts,
       scheduled_at, idempotency_key, correlation_id, created_at
FROM jobs
ORDER BY created_at DESC;

SELECT id, project_id, cron, queue, task_name, enabled,
       next_run_at, last_run_at
FROM schedules
ORDER BY created_at DESC;

SELECT schedule_id, scheduled_for, job_id, created_at
FROM scheduled_occurrences
ORDER BY scheduled_for DESC;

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
gofmt -l cmd internal sdk
go vet ./...
go build ./...
go test -count=1 ./...
go test -race -count=1 ./...
```

Also run the PostgreSQL and Redis integration suite with
`RELAY_TEST_DATABASE_URL` and `RELAY_TEST_REDIS_ADDR` pointed at
disposable services, verify migrations against a clean database, and check
that no secrets or local environment files are staged. These are the same
checks run by `.github/workflows/ci.yml`; see Continuous integration above
for the exact commands and failure meanings.
