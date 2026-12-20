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
                    (planned)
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
-   Writes an outbox event in the same database transaction as a new job
    (planned).
-   Exposes health and readiness endpoints.

### Worker process

-   Registers task handlers.
-   Consumes messages from Redis Streams (planned).
-   Executes handlers with bounded concurrency.
-   Records attempts and outcomes.
-   Acknowledges messages only after the outcome is durably recorded.
-   Reports heartbeats and supports graceful shutdown.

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

A running execution process or worker instance. Future worker records
will include identity, heartbeat, capacity, and status.

### Outbox event

A durable record of an event that must be published to the queue
transport. It is written in the same transaction as the associated job.

## 6. Job lifecycle

Initial and planned states:

``` text
pending -----> processing -----> completed
                  |
                  +-----------> failed
                  |
                  +-----------> pending (retry scheduled)
                  |
                  +-----------> dead (attempt limit reached)

scheduled --------------------> pending
```

The exact transition rules will be implemented in the job service and
worker state machine. Clients must not be allowed to arbitrarily set
internal execution states.

## 7. Reliability model

Relay should promise **at-least-once delivery**, not exactly-once
execution.

A worker may complete a side effect and crash before acknowledging the
message. The message can then be delivered again. Therefore:

-   Handlers should be idempotent where possible.
-   Relay should support idempotency keys for job submission.
-   Workers should use bounded execution leases or visibility timeouts.
-   Acknowledgement must follow durable outcome recording.
-   Abandoned pending messages must be reclaimable.
-   Retry and dead-letter transitions must be explicit and observable.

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

### Redis is not the source of truth

PostgreSQL owns durable job state and execution history. Redis Streams
transports work between Relay processes. Recovery procedures must
reconcile transport state with durable database state.

## 8. Concurrency and scaling

-   API instances can scale horizontally behind a reverse proxy.
-   Worker instances can scale independently from API instances.
-   Each worker uses a bounded goroutine pool.
-   Queue-level concurrency limits should be enforced centrally or
    through carefully designed distributed coordination.
-   Database connection pools must be sized against the total number of
    deployed processes.

Avoid assuming that an in-memory mutex protects state across multiple
worker processes.

## 9. Security boundaries

Planned security controls:

-   Project-scoped API keys.
-   Store only hashed API key material.
-   Revoke and rotate keys.
-   Enforce payload size limits.
-   Validate queue and task identifiers.
-   Apply per-project rate limits and quotas.
-   Never log secrets or unrestricted sensitive payloads.
-   Use TLS and managed secrets in hosted environments.

The Phase 1 development API does not yet provide authentication and must
not be treated as safe for public exposure.

## 10. Observability

Planned metrics include:

-   Jobs submitted, completed, retried, and failed.
-   Queue depth and oldest pending-job age.
-   Job execution duration.
-   Worker concurrency and heartbeat age.
-   Outbox backlog and publication delay.
-   Redis pending-entry count.
-   Database connection pool usage.

Logs should be structured and include job ID, queue, attempt number, and
worker ID where available. Avoid logging full job payloads by default.

## 11. Architecture evolution

The initial implementation keeps domain logic in `internal/` packages.
Process-specific composition belongs in `cmd/`.

Do not split components into networked microservices until there is a
demonstrated scaling, ownership, or operational reason to do so.
