# Relay Architecture

## 1. Purpose

Relay accepts asynchronous jobs from client applications, persists them,
distributes them to workers, and tracks their execution lifecycle.

The architecture is a **modular monolith with independently deployable
processes**. The codebase shares domain and infrastructure packages,
while API, worker, and scheduler processes have separate entry points
and runtime responsibilities.

This avoids premature microservice complexity while preserving clear
process boundaries.

## 2. High-level topology

``` text
                  Client applications
                 Go SDK / REST clients
                          |
                          v
                  +---------------+
                  |   Relay API   |
                  | HTTP + domain |
                  +-------+-------+
                          |
                          v
                  +---------------+
                  |  PostgreSQL   |
                  | durable state |
                  +-------+-------+
                          |
                 Transactional outbox
                          |
                          v
                  +---------------+
                  | Redis Streams |
                  | message relay |
                  +-------+-------+
                          |
                 +--------+--------+
                 |                 |
                 v                 v
            +---------+       +---------+
            | Worker  |       | Worker  |
            | process |       | process |
            +---------+       +---------+

                  +-------------------+
                  | Scheduler process |
                  | cron -> occurrences|
                  +---------+---------+
                            |
                            v
                  PostgreSQL outbox
                  (existing dispatch path)
```

The dashboard is a later client of the API and its real-time event
interface.

## 3. Process responsibilities

### API process

-   Accepts and validates client requests.
-   Authenticates clients with project API keys (Bearer, hashed at rest)
    and enforces project ownership in the repository layer.
-   Creates and reads durable job records.
-   Writes an outbox event in the same database transaction as a new job.
-   Exposes health and readiness endpoints.

### Worker process

-   Registers task handlers.
-   Consumes messages from Redis Streams as part of a consumer group.
-   Executes handlers with bounded concurrency.
-   Records attempts and outcomes in PostgreSQL.
-   Acknowledges messages only after the outcome is durably recorded.
-   Reports heartbeats and supports graceful shutdown.
-   Runs the transactional outbox publisher, which reads unpublished
    events with `FOR UPDATE SKIP LOCKED` and publishes them to the
    `relay:jobs` stream. Publishing may repeat after a crash; consumers
    tolerate duplicate delivery.
-   Promotes due `scheduled` jobs (delayed submissions and retries) back
    to `pending` and inserts their dispatch outbox events in the same
    transaction that publishes outbox events.
-   Reconciles stranded `pending` jobs: when a job's last recorded dispatch
    is older than the reconciliation threshold and no unpublished dispatch
    event exists, it inserts a fresh dispatch event. `FOR UPDATE SKIP
    LOCKED` selection plus a partial unique index (one unpublished dispatch
    event per job) make concurrent reconcilers safe.
-   Runs bounded cleanup of terminal jobs past their retention period and,
    in the same transaction, deletes any `scheduled_occurrences` rows
    linked to those expired jobs.
-   Periodically reconciles PostgreSQL state by recovering stale
    `processing` jobs whose execution lease has expired, even when the
    corresponding Redis pending message was lost.

### Scheduler process

-   Polls durable `schedules` rows whose `next_run_at` is due and claims
    them with `FOR UPDATE SKIP LOCKED`, allowing multiple scheduler
    instances to run concurrently.
-   Evaluates cron expressions in UTC using `robfig/cron/v3` (standard
    five-field syntax plus descriptors such as `@hourly`, `@daily`, and
    `@every 15m`).
-   In one transaction per due schedule (using an inner savepoint so only a
    failed schedule rolls back), creates a `scheduled_occurrences` row, a
    normal `pending` job with deterministic idempotency and correlation
    keys, and a dispatch outbox event, then advances `next_run_at`. The
    unique `(schedule_id, scheduled_for)` constraint and deterministic keys
    prevent duplicates.
-   Never executes job handlers directly and never publishes to Redis;
    generated jobs use the existing outbox publisher, Redis Streams, and
    worker pipeline.
-   Coalesces missed intervals after downtime: a due schedule materializes
    one occurrence for its overdue `next_run_at` and advances to the first
    occurrence after the current time, avoiding an unbounded catch-up
    backlog. A quota or validation failure rolls back only that schedule's
    savepoint so other due schedules proceed; the failed schedule remains
    due for retry on the next poll and records `last_attempt_at`, which
    orders later claims so persistently failing schedules rotate behind
    other due schedules instead of starving them.
-   Rejects timezone-prefixed cron expressions (`TZ=`/`CRON_TZ=`) and forces
    UTC evaluation for all schedules.
-   Enforces the project schedule quota under a project-row lock when
    creating schedules, in the same transaction as the insert.
-   Exposes its own Prometheus metrics listener on loopback by default.

## 4. Technology choices

  -----------------------------------------------------------------------
  Concern                 Choice                  Reason
  ----------------------- ----------------------- -----------------------
  Language                Go                      Concurrency, deployment
                                                  simplicity, strong
                                                  standard library

  HTTP routing            Chi                     Small, composable
                                                  router

  PostgreSQL access       pgx                     Native PostgreSQL
                                                  support and connection
                                                  pooling

  Queue transport         Redis Streams           Consumer groups and
                                                  pending-entry recovery

  Schema migrations       Goose                   Versioned SQL
                                                  migrations

  Query generation        sqlc                    Typed query interfaces
                                                  as the data layer grows

  Local infrastructure    Docker Compose          Reproducible
                                                  development environment

  Scheduling              robfig/cron/v3         Standard UTC cron parsing
                                                  and descriptors

  Metrics                 Prometheus client_golang Bounded-cardinality
                                                  internal metrics listeners

  Frontend                Next.js + TypeScript    Separate dashboard
                                                  client
  -----------------------------------------------------------------------

## 5. Domain model

### Queue

A named logical destination for jobs. Queue configuration can later
include concurrency limits, rate limits, and retention settings.

### Job

A unit of asynchronous work. It contains:

-   A unique identifier.
-   Queue association.
-   Task name.
-   JSON payload.
-   Priority.
-   Current lifecycle status.
-   Attempt counters and limits.
-   Optional scheduled time.
-   Optional idempotency key.
-   Optional correlation ID propagated from `X-Request-ID` (or derived
    deterministically for scheduled occurrences).
-   Creation and update timestamps.

### Schedule and scheduled occurrence

A schedule is a project-scoped recurring job definition: cron expression,
queue, task name, payload, priority, `max_attempts`, enabled flag, and
`next_run_at`/`last_run_at`. A scheduled occurrence records one
`(schedule_id, scheduled_for)` firing linked to the generated job, with a
unique constraint on the pair. Occurrences are created atomically with
their job and outbox event. Occurrence history follows job retention:
deleting a schedule cascades its occurrences, and the worker cleanup
deletes occurrence rows together with their expired generated jobs.

### Job attempt

An individual execution attempt. Attempts are separate records so
failures and retries do not overwrite execution history.

### Worker

A running execution process or worker instance. The current worker has
an identity composed from hostname, PID, and random bytes; its heartbeat
and concurrency are stored as an expiring Redis key. Durable worker
records with capacity and status history are a later concern.

### Outbox event

A durable record of an event that must be published to the queue
transport. It is written in the same transaction as the associated job.

## 6. Job lifecycle

Current job transitions:

``` text
pending -----> processing -----> completed
   |  \            |  \
   |   \           |   +-------> scheduled (transient failure, backoff)
   |    \          |                |
   |     +-------->+-----------> dead (attempt limit or permanent failure)
   |    canceled   |                ^
   |               |     lease expiry/recovery (attempt limit)
   v               v
canceled <--- any non-terminal state via POST /jobs/{id}/cancel

   ^            (processing: attempt marked canceled, handler context
   |             cancelled cooperatively; outcome cannot overwrite)
   +<----------- due retry/delayed promotion via outbox

scheduled ---(scheduled_at <= NOW())---> pending (outbox dispatch)
pending ---(dispatch older than reconcile threshold)---> pending
            (redispatched through a new outbox event)
```

Job attempts separately transition `processing` -> `completed`,
`failed`, or `canceled`. Terminal jobs (`completed`, `failed`, `dead`,
`canceled`) record `finished_at`; cancellation also records `canceled_at`. Failed attempts retain `error_message` and timestamps. Jobs
with remaining attempts and transient failures become `scheduled` with
an exponential backoff delay; due jobs are promoted back to `pending`
by the outbox publisher. Permanent failures (missing handler, handler
panic, or an error wrapped with `worker.Permanent`) move directly to
`dead` without further retries. When `max_attempts` is reached, the job
becomes `dead` (the dead-letter state). Stale `processing` jobs whose
execution lease expired are failed as `execution lease expired` and
either retried with backoff or moved to `dead`. The schema still
reserves job-level `failed`, but it is not emitted; clients must not be
allowed to arbitrarily set internal execution states.

## 7. Reliability model

Relay should promise **at-least-once delivery**, not exactly-once
execution.

A worker may complete a side effect and crash before acknowledging the
message. The message can then be delivered again. Therefore:

Implemented protections:

-   Workers use bounded execution leases and pending-message visibility
    timeouts.
-   Acknowledgement happens only after durable outcome recording.
-   Abandoned pending messages are reclaimable via consumer-group
    pending-entry recovery.
-   Attempt failures are recorded durably; bounded retries are dispatched
    through the outbox with capped exponential backoff and exhausted jobs
    become `dead`.
-   Stale processing jobs are recovered from PostgreSQL using the
    execution lease, not solely from Redis pending entries, so a lost
    queue message cannot leave a job indefinitely in `processing`.
-   Delayed submissions and retries use the `scheduled` state and are
    promoted through the same transactional outbox path.
-   Job submission supports idempotency keys: identical replays return the
    existing job, while conflicting requests with the same key return a
    conflict. Concurrent submissions with the same key are deduplicated
    by a unique database index.
-   Dead jobs remain inspectable through job retrieval and attempt
    history endpoints, including failure messages.
-   Recurring schedules claim due rows with `FOR UPDATE SKIP LOCKED` and
    create occurrences, jobs, and outbox events atomically; unique
    constraints and deterministic idempotency/correlation keys make
    concurrent schedulers and retries duplicate-safe. A crash rolls back
    the schedule savepoint and the still-due schedule is retried after
    restart.
-   Quota failures during schedule materialization roll back that
    schedule only and leave it due for recovery once capacity is freed.

Remaining requirements:

-   Handlers must still be idempotent for side effects because delivery
    and execution are at-least-once, and a handler may run again after a
    lease expiry or duplicate delivery. This is inherent to at-least-once
    semantics and cannot be removed by the framework.
-   Redis reconciliation redispatches stranded pending jobs, but a job can
    still be delivered more than once (the healthy at-least-once case) and
    queue messages for canceled jobs remain harmless no-ops.
-   Queue-level rate limiting (as opposed to concurrency limits) and
    per-queue handler timeouts are not implemented yet.
-   Cron schedules are UTC-only and coalesce missed intervals rather than
    backfilling them; there is no schedule occurrence-history API yet.
    Occurrence rows are cleaned up only through job retention cleanup or
    deleting the schedule.

### Transactional outbox

The API must not independently commit a job to PostgreSQL and then
attempt to publish it to Redis as an unrelated operation.

Instead, one database transaction should:

1.  Insert the job.
2.  Insert an outbox event describing the dispatch.
3.  Commit both records together.

A publisher reads unpublished outbox events, sends them to Redis, and
records publication progress. Publishing may happen more than once, so
consumers must tolerate duplicate messages.

The current queue transport uses the `relay:jobs` stream and the
`relay-workers` consumer group. Messages contain the job ID and its
correlation ID; workers load the authoritative job record from PostgreSQL
before executing it and include the correlation ID in execution logs.

`XACK` only clears a consumer group's pending entry; it does not delete the
stream entry. The worker therefore runs a bounded retention pass
(`REDIS_STREAM_RETENTION_*`) that keeps the transport from growing without
bound. A Lua script computes a safe boundary across every consumer group:
the minimum of each group's last-delivered ID and oldest pending ID. Entries
below that boundary have been delivered and acknowledged everywhere, so
they are no longer needed for delivery or recovery. Entries at or above it
are retained: undelivered entries sit above last-delivered ID, and pending
entries are protected by the oldest-pending bound. The script also applies a
minimum-age cutoff and deletes at most the configured batch size, all
atomically. Relay's required `relay-workers` group must be present, and the
state of every existing group must be readable; otherwise trimming is
skipped. Additional groups are included in the boundary while they exist,
but they are not registered as durable required groups. A short Redis lock
ensures only one worker replica trims per interval; correctness does not
depend on the lock because the script itself is atomic and idempotent.
Groups created for replay must start at the current stream ID (or later),
because trimmed acknowledged history cannot be replayed. PostgreSQL job
recovery and Redis consumer-group replay are separate mechanisms: job
recovery can redispatch pending work, but it cannot reconstruct a group's
deleted replay history.

Workers claim a job by atomically creating an attempt and moving it to
`processing`. A processing job whose attempt lease has expired can be
claimed again, and the expired attempt is recorded as failed. Handler
failures are recorded as failed attempts: with remaining attempts and a
transient error, the job is moved to `scheduled` with capped exponential
backoff (`WORKER_RETRY_BASE_DELAY`/`WORKER_RETRY_MAX_DELAY`, with
configurable `WORKER_RETRY_JITTER` clamped to those bounds, and optional
per-queue retry overrides) and later
promoted to `pending` with a new outbox dispatch event. Permanent
failures, missing handlers, and exhausted attempt limits move the job to
`dead`. Pending queue messages idle longer than the visibility timeout
are reclaimed with `XAUTOCLAIM`, following pagination cursors. Worker
heartbeats are stored as expiring Redis keys keyed by worker ID.

### Projects, API keys, and the Go SDK

Each API key belongs to one project; queues and jobs carry `project_id`
and every API-facing repository query is project-scoped (other projects'
resources appear as `404`). Keys are high-entropy `rl_live_...` secrets;
only SHA-256 hashes are stored, plaintext is returned once at creation or
rotation, and rotation (issue replacement + revoke old) is one transaction.
Admin provisioning (`/v1/admin/*`) is guarded by a server-side bootstrap
token compared in constant time and is unavailable (404) when unset.
Workers execute jobs without project scoping — project isolation is an
API/repository boundary, not an execution-path restriction. The Go SDK
lives in `sdk/` (package `relayclient`) with its own API types; the REST
contract is specified in `docs/openapi.yaml` (OpenAPI 3.1) and checked by
a contract test.

Rate limiting uses atomic fixed-window counters in Redis (Lua `INCR` +
expiry), bucketed per IP pre-auth and per project post-auth, shared
safely across API instances; Redis outages fail open with a warning log.
Quotas are enforced in PostgreSQL under a per-project row lock inside the
creation transaction (active jobs, queues, API keys, schedules), so
concurrent requests cannot exceed them; per-project columns override
global env defaults. The Go SDK sends a stable per-operation
`X-Request-ID` header across retries; it retries `rate_limited` 429s
(including `Retry-After`, capped by `MaxDelay`, and context cancellation)
and never retries `quota_exceeded`.

### Queue configuration and retention

Queues may define `max_concurrency` (enforced cross-worker in the claim
transaction by counting lease-valid processing jobs under a queue-row lock),
`default_max_attempts` (used only when a job omits `max_attempts`), and
retry-delay overrides. Unset queue settings fall back to worker-global
configuration. Terminal jobs are deleted by a bounded background cleanup
only after their per-status retention period, never while pending,
scheduled, or processing. In the same transaction, cleanup deletes
`scheduled_occurrences` rows linked to those expired jobs, so occurrence
history does not grow indefinitely after generated jobs are purged.
Schedules that fail materialization remain due and rotate behind other
due schedules via `last_attempt_at`, preventing starvation.

### Redis is not the source of truth

PostgreSQL owns durable job state and execution history. Redis Streams
transports work between Relay processes. Recovery procedures must
reconcile transport state with durable database state.

### Backup and recovery

The durable state in PostgreSQL is backed up with the standalone
`relay-backup` command: custom-format `pg_dump` archives accompanied by a
JSON manifest with timestamp, database name, PostgreSQL/pg_dump versions,
size, and SHA-256 checksum. Verification checks the manifest, file
regularity, size, checksum, and `pg_restore --list` archive readability
without modifying any database. Restore refuses non-empty targets, verifies
the archive before connecting to the target, and runs `pg_restore` in a
single transaction without owner/privilege copies.

The implemented strategy is backup-only daily logical backups with initial
targets of 24-hour RPO and 60-minute RTO for small-instance recovery
exercises. It does not implement WAL archiving, PITR, continuous archiving,
or off-site/encrypted storage; those remain production operator
responsibilities. Redis can be rebuilt empty: workers recreate the consumer
group, the outbox publisher republishes unpublished events, and
reconciliation redispatches stranded pending jobs. Because Relay is
at-least-once, jobs restored to pre-backup states may execute again and
handlers must remain idempotent. See
[Backup and Recovery Runbook](BACKUP_RECOVERY.md).

## 8. Concurrency and scaling

-   API instances can scale horizontally behind a reverse proxy.
-   Worker instances can scale independently from API instances.
-   Each worker uses a bounded goroutine pool sized by
    `WORKER_CONCURRENCY`.
-   Queue-level concurrency limits are enforced in PostgreSQL claim
    transactions (see above); queue-level rate limiting is a future concern.
-   Database connection pools must be sized against the total number of
    deployed processes.

Avoid assuming that an in-memory mutex protects state across multiple
worker processes.

## 9. Security boundaries

Current controls:

-   Strict startup configuration validation with secret-safe error messages;
    `APP_ENV=production`/`staging` require verified PostgreSQL TLS
    (`sslmode=verify-ca`/`verify-full`), Redis TLS plus password/ACL
    authentication, and non-wildcard internal metrics listeners. Local
    development keeps safe defaults (including `sslmode=disable` and plain
    loopback Redis) and loads `.env` only when `APP_ENV` is unset or
    `development`.
-   Redis transport supports verified TLS (custom CA/optional client
    certificate/server-name override, TLS 1.2+, no insecure skip-verify) and
    optional ACL username plus password auth; credentials are never logged.
-   Client-IP resolution honors `X-Forwarded-For`/`X-Real-IP` only when the
    direct peer is in configured `TRUSTED_PROXIES`; right-to-left parsing
    rejects spoofed headers from direct clients/untrusted proxies, malformed
    headers fall back to the peer, IPv4/IPv6 are canonicalized, and rate-limit
    buckets remain bounded.
-   Enforce a 1 MiB request body limit and configurable request header/read/
    write/idle timeouts on job, queue, schedule, and auth endpoints.
-   Validate queue and task identifiers, payload JSON, and enum ranges.
-   Structured logs include request, correlation, job, queue, attempt, and
    worker identifiers where available and do not log full job payloads,
    credentials, or tokens by default.
-   Database errors are not exposed to API clients.
-   Bearer API-key authentication (SHA-256 hashed keys, revocation,
    rotation), project-scoped authorization enforced in PostgreSQL
    queries, and bootstrap-token-only admin provisioning (constant-time
    comparison).
-   Redis-backed per-IP/per-project rate limiting (fails open on Redis outage,
    PostgreSQL quotas remain authoritative) and PostgreSQL-enforced project
    quotas for active jobs, queues, API keys, and schedules.
-   Prometheus metrics listeners bind to loopback by default (`127.0.0.1`),
    reject wildcard binds in production/staging, and use bounded label values
    only (normalized HTTP method, status class).
-   Invalid client-supplied `X-Request-ID` values are not persisted;
    correlation IDs are limited to 128 printable ASCII characters.
-   `GET /healthz` is a dependency-free liveness check; `GET /readyz` checks
    PostgreSQL readiness with a bounded timeout and returns generic `503 NOT
    READY` without internal error details.
-   Graceful shutdown honors `SHUTDOWN_TIMEOUT`; API closes database/Redis
    clients and metrics listeners, worker drains/cancels in-flight handlers
    without acknowledging before durable outcome persistence, and scheduler
    stops between/through transaction rollback safely.
-   Multi-target non-root container images run with explicit exec entrypoints;
    the hardened production Compose example uses read-only root filesystems,
    dropped capabilities, `no-new-privileges`, resource limits, restart
    policies, private PostgreSQL/Redis networks, loopback-only API publishing,
    and no privileged containers or Docker socket mounts. See
    [Deployment and Security](DEPLOYMENT.md).

Planned security controls / operator responsibilities:

-   Per-key scopes beyond project membership (all keys in a project are
    equally privileged today).
-   TLS termination for public client traffic is provided by an operator
    reverse proxy; Relay does not serve HTTPS itself. Provision/manage
    PostgreSQL/Redis TLS server certificates, reverse-proxy configuration,
    secret stores, and network firewalls in the deployment environment.

## 10. Observability

Structured JSON logs cover API startup and shutdown, per-request HTTP
logs with request ID, outbox publication counts and errors, worker
lifecycle and heartbeats, job attempts, outcome persistence failures, and
schedule processing. Logs include job ID, queue, task name, attempt
number, worker ID, and correlation ID where available. Full job payloads
are not logged by default. Every API response returns `X-Request-ID`;
valid client-supplied values become the job `correlation_id` and are
propagated through outbox events, Redis Streams messages, and worker
logs.

Prometheus metrics are served on separate internal listeners per process:

-   API: `METRICS_ADDR` (default `127.0.0.1:9090`)
-   Worker: `WORKER_METRICS_ADDR` (default `127.0.0.1:9091`)
-   Scheduler: `SCHEDULER_METRICS_ADDR` (default `127.0.0.1:9092`)

Set any address to an empty string to disable that listener. Metrics are
not mounted on the public API router. A metrics listener that cannot bind
its configured address fails process startup rather than serving silently
without metrics; each process has its own registry, so multiple processes
expose independent metrics.

Implemented metrics:

-   `relay_jobs_submitted_total` (new API submissions, excluding
    idempotent replays and scheduled occurrences)
-   `relay_jobs_completed_total`, `relay_jobs_retried_total`,
    `relay_jobs_failed_total`, `relay_attempts_failed_total`
-   `relay_execution_duration_seconds` (handler execution histogram)
-   `relay_http_requests_total` and `relay_http_request_duration_seconds`
    with bounded `method` (standard HTTP verbs or `OTHER`) and `code`
    (`1xx`--`5xx`) labels
-   `relay_worker_concurrency` and `relay_worker_heartbeat_age_seconds`
    reported by each worker process
-   Scheduler metrics: `relay_scheduler_ticks_total{outcome}` with bounded
    `outcome` (`ok` or `error`), `relay_scheduler_tick_duration_seconds`,
    `relay_scheduler_occurrences_created_total`,
    `relay_scheduler_occurrences_skipped_total`, and
    `relay_scheduler_occurrence_failures_total`
-   Redis Stream retention: `relay_redis_stream_retention_runs_total`
    with bounded `outcome` (`success`, `error`, `skipped`),
    `relay_redis_stream_retention_entries_removed_total`,
    `relay_redis_stream_retention_duration_seconds`, and
    `relay_redis_stream_retention_last_success_timestamp_seconds`
-   Scrape-time gauges: `relay_db_pool_connections_*`,
    `relay_redis_pending_messages`, `relay_redis_stream_length`,
    `relay_worker_heartbeats_active`, `relay_queue_depth`,
    `relay_oldest_pending_age_seconds`, `relay_outbox_backlog`, and
    `relay_scheduler_due_schedules`

Metric labels are deliberately bounded and never include job IDs,
correlation IDs, request IDs, arbitrary project IDs, queue/task names, or
unrestricted client strings.

### Production deployment topology

The API is the only public application port. It runs behind an operator TLS
reverse proxy; PostgreSQL, Redis, worker/scheduler, and metrics listeners stay
on private networks. Production uses TLS for PostgreSQL and Redis transport,
injected secrets, non-root read-only containers, and the strict configuration
validation described above. See
[Deployment and Security](DEPLOYMENT.md) for topology, procedures, rollback,
and invariants, and [Backup and Recovery](BACKUP_RECOVERY.md) for backup/restore.

## 11. Architecture evolution

The initial implementation keeps domain logic in `internal/` packages.
Process-specific composition belongs in `cmd/`.

Do not split components into networked microservices until there is a
demonstrated scaling, ownership, or operational reason to do so.
