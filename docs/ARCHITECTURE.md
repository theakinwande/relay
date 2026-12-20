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

                  Scheduler process
                 (planned; persists
                  due job occurrences)
```

The dashboard is a later client of the API and its real-time event
interface.

## 3. Process responsibilities

### API process

-   Accepts and validates client requests.
-   Authenticates clients (planned).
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

### Scheduler process

-   Finds due scheduled jobs.
-   Creates or releases job occurrences safely.
-   Prevents duplicate occurrences using database constraints or
    idempotency keys.
-   Publishes work through the same durable dispatch path.

The scheduler must not become a second, competing implementation of job
execution.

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
-   Creation and update timestamps.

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
   ^              |
   |              +-----------> pending (retry while attempts remain)
   |              |
   |              +-----------> dead (attempt limit reached)
   |
   +--------------------------- (retry dispatch through outbox)

scheduled --------------------> pending (planned delayed jobs)
```

Job attempts separately transition `processing` -> `completed` or
`failed`. The `scheduled` job status and delayed delivery are planned for
Phase 3. Job-level `failed` is reserved in the schema but is not
currently emitted; exhausted jobs become `dead`. Clients must not be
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
    through the outbox and exhausted jobs become `dead`.

Remaining requirements:

-   Handlers should be idempotent where possible.
-   Relay should support idempotency keys for job submission.
-   Retry backoff and dead-letter policies should be explicit and
    observable.
-   Scheduled and delayed jobs should flow through the same dispatch path.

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
`relay-workers` consumer group. Messages contain the job ID; workers load
the authoritative job record from PostgreSQL before executing it.

Workers claim a job by atomically creating an attempt and moving it to
`processing`. A processing job whose attempt lease has expired can be
claimed again, and the expired attempt is recorded as failed. Handler
failures are recorded as failed attempts: jobs return to `pending` with
a new outbox dispatch event until `max_attempts` is reached, after which
they move to `dead`. Pending queue messages idle longer than the
visibility timeout are reclaimed with `XAUTOCLAIM`. Worker heartbeats
are stored as expiring Redis keys keyed by worker ID.

### Redis is not the source of truth

PostgreSQL owns durable job state and execution history. Redis Streams
transports work between Relay processes. Recovery procedures must
reconcile transport state with durable database state.

## 8. Concurrency and scaling

-   API instances can scale horizontally behind a reverse proxy.
-   Worker instances can scale independently from API instances.
-   Each worker uses a bounded goroutine pool sized by
    `WORKER_CONCURRENCY`.
-   Queue-level concurrency limits should be enforced centrally or
    through carefully designed distributed coordination.
-   Database connection pools must be sized against the total number of
    deployed processes.

Avoid assuming that an in-memory mutex protects state across multiple
worker processes.

## 9. Security boundaries

Current controls:

-   Enforce a 1 MiB request body limit on job creation.
-   Validate queue and task identifiers, payload JSON, and enum ranges.
-   Structured logs include job, queue, attempt, and worker identifiers
    where available and do not log full job payloads by default.
-   Database errors are not exposed to API clients.

Planned security controls:

-   Project-scoped API keys.
-   Store only hashed API key material.
-   Revoke and rotate keys.
-   Apply per-project rate limits and quotas.
-   Use TLS and managed secrets in hosted environments.

The current development API does not yet provide authentication and must
not be treated as safe for public exposure.

## 10. Observability

Structured JSON logs currently cover API startup and shutdown, HTTP
requests, outbox publication counts and errors, worker lifecycle and
heartbeats, job attempts, and outcome persistence failures.

Planned metrics include:

-   Jobs submitted, completed, retried, and failed.
-   Queue depth and oldest pending-job age.
-   Job execution duration.
-   Worker concurrency and heartbeat age.
-   Outbox backlog and publication delay.
-   Redis pending-entry count.
-   Database connection pool usage.

Logs include job ID, queue, task name, attempt number, and worker ID
where available. Avoid logging full job payloads by default.

## 11. Architecture evolution

The initial implementation keeps domain logic in `internal/` packages.
Process-specific composition belongs in `cmd/`.

Do not split components into networked microservices until there is a
demonstrated scaling, ownership, or operational reason to do so.
