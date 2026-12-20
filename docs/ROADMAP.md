# Relay Roadmap

This roadmap describes intended milestones. A feature is not complete
merely because it appears here; update its status only after
implementation and tests exist.

## Phase 1 --- Foundation and job submission API

**Goal:** establish the codebase, local infrastructure, initial schema,
and durable API.

-   [x] Go module and initial package structure
-   [x] PostgreSQL and Redis development services
-   [x] Initial database schema
-   [x] Configuration loading
-   [x] PostgreSQL connection pool
-   [x] `GET /healthz`
-   [x] `GET /readyz`
-   [x] `POST /v1/jobs`
-   [x] `GET /v1/jobs/{id}`
-   [x] Automated handler and config/validation unit tests (`TestRepositoryCreateAndGetByID` is written and skips unless `RELAY_TEST_DATABASE_URL` is set)
-   [x] Strict startup configuration validation
-   [x] Structured logging and request IDs

## Phase 2 --- Reliable dispatch and worker execution

**Goal:** submit a job and execute it in a separate worker process.

-   [ ] Transactional outbox table and publisher
-   [ ] Redis Streams producer
-   [ ] Consumer groups
-   [ ] Worker process and task-handler registry
-   [ ] Bounded goroutine worker pool
-   [ ] Durable attempt records
-   [ ] Acknowledgement after durable outcome
-   [ ] Pending-message recovery
-   [ ] Worker heartbeat and graceful shutdown
-   [ ] Integration tests with multiple worker instances

## Phase 3 --- Reliability and job controls

**Goal:** handle common failure and operational scenarios.

-   [ ] Exponential retry backoff
-   [ ] Delayed jobs
-   [ ] Dead-letter handling
-   [ ] Idempotency-key support
-   [ ] Job cancellation where safe
-   [ ] Job listing, filtering, and pagination
-   [ ] Queue configuration and limits
-   [ ] Retention and cleanup policies

## Phase 4 --- Developer experience

**Goal:** make Relay usable by application developers.

-   [ ] Go SDK
-   [ ] API key creation, hashing, rotation, and revocation
-   [ ] Project and tenant boundaries
-   [ ] OpenAPI specification
-   [ ] Examples and quick-start applications
-   [ ] Rate limiting and quotas
-   [ ] SDK integration tests

## Phase 5 --- Scheduling and observability

**Goal:** support recurring work and operational visibility.

-   [ ] Scheduler process
-   [ ] Cron-based recurring jobs
-   [ ] Duplicate-safe scheduled occurrences
-   [ ] Prometheus metrics
-   [ ] Structured logs and correlation IDs
-   [ ] Execution latency and throughput metrics
-   [ ] Queue depth and worker health metrics

## Phase 6 --- Dashboard and deployment

**Goal:** deliver a usable operator experience and deployable service.

-   [ ] Next.js dashboard
-   [ ] Live job updates
-   [ ] Job detail and attempt history
-   [ ] Queue and worker views
-   [ ] Docker Compose application profile
-   [ ] CI pipeline
-   [ ] Production configuration and secrets handling
-   [ ] Cloud deployment
-   [ ] Load, failure, and recovery testing

## Release quality gates

Before calling Relay production-ready, verify:

-   Accepted jobs survive API restarts.
-   Outbox events are eventually published after temporary Redis
    outages.
-   Duplicate delivery does not create unsafe duplicate side effects
    when handlers use idempotency correctly.
-   Workers recover abandoned messages.
-   Retries are bounded and observable.
-   Tenant boundaries are enforced.
-   Secrets are not exposed in logs or responses.
-   Database migrations and backup/restore procedures are tested.
-   Load and failure tests have documented results.
