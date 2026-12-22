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
-   [x] Automated handler, config, validation, and PostgreSQL repository tests (integration tests run when `RELAY_TEST_DATABASE_URL` is set)
-   [x] Strict startup configuration validation
-   [x] Structured logging and request IDs

## Phase 2 --- Reliable dispatch and worker execution

**Goal:** submit a job and execute it in a separate worker process.

-   [x] Transactional outbox table and publisher
-   [x] Redis Streams producer
-   [x] Consumer groups
-   [x] Worker process and task-handler registry
-   [x] Bounded goroutine worker pool
-   [x] Durable attempt records
-   [x] Acknowledgement after durable outcome
-   [x] Pending-message recovery
-   [x] Worker heartbeat and graceful shutdown
-   [x] Integration tests with multiple worker instances

## Phase 3 --- Reliability and job controls

**Goal:** handle common failure and operational scenarios.

-   [x] Exponential retry backoff
-   [x] Delayed jobs
-   [x] Dead-letter handling
-   [x] Idempotency-key support
-   [x] Job cancellation where safe
-   [x] Job listing, filtering, and pagination
-   [x] Redis reconciliation and redispatch of stranded pending jobs
-   [x] Configurable retry jitter
-   [x] Queue configuration and limits
-   [x] Retention and cleanup policies

## Phase 4 --- Developer experience

**Goal:** make Relay usable by application developers.

-   [x] Go SDK
-   [x] API key creation, hashing, rotation, and revocation
-   [x] Project and tenant boundaries
-   [x] OpenAPI specification
-   [x] Examples and quick-start applications
-   [x] Rate limiting and quotas
-   [x] SDK integration tests

## Phase 5 --- Scheduling and observability

**Goal:** support recurring work and operational visibility.

-   [x] Scheduler process
-   [x] Cron-based recurring jobs (UTC-only)
-   [x] Duplicate-safe scheduled occurrences
-   [x] Failure rotation and atomic rollback for failing schedule ticks
-   [x] Project schedule quotas
-   [x] Occurrence cleanup with expired job retention
-   [x] Prometheus metrics
-   [x] Structured logs and correlation IDs
-   [x] Execution latency and throughput metrics
-   [x] Queue depth and worker health metrics
-   [x] Safe Redis Stream retention for acknowledged history

## Phase 6 --- Dashboard and deployment

**Goal:** deliver a usable operator experience and deployable service.

-   [ ] Next.js dashboard
-   [ ] Live job updates
-   [ ] Job detail and attempt history
-   [ ] Queue and worker views
-   [ ] Docker Compose application profile (hardened production example exists in `docker-compose.prod.yml`; not a full app-profile workflow)
-   [x] CI pipeline
-   [x] Production configuration and secrets handling
-   [x] Hardened multi-target container images and production Compose example
-   [x] PostgreSQL/Redis TLS and trusted-proxy client-IP handling
-   [x] Deployment and security runbook (`docs/DEPLOYMENT.md`)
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
-   Database migrations and backup-only PostgreSQL restore procedures are
    tested; production RPO/RTO targets, PITR/WAL archiving, encrypted
    off-site backup storage, and load/recovery tests require environment
    validation (see `docs/BACKUP_RECOVERY.md`).
-   Load and failure tests have documented results.
