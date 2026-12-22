# Changelog

All notable changes to Relay are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[Semantic Versioning](https://semver.org/). Relay is pre-1.0: minor versions
may contain incompatible changes, documented in the release notes.

Release tags are not created by this file. Entries marked `unreleased` have
not been tagged or published.

## [Unreleased]

## [0.1.0-rc.1] - unreleased

First controlled release candidate. It has not been tagged, published, or
deployed to staging.

### Added

-   Distributed job execution: HTTP API, worker pool, standalone scheduler,
    PostgreSQL as the durable source of truth, and Redis Streams as the
    delivery transport.
-   Transactional outbox with a publisher that tolerates duplicate
    publication and a Redis consumer group for workers.
-   Bounded exponential retry backoff with configurable jitter, delayed jobs,
    dead-letter state, durable attempt history, and job cancellation.
-   Worker recovery of stale `processing` jobs from PostgreSQL leases,
    reclaim of abandoned Redis pending messages, heartbeats, and graceful
    shutdown. Delivery is at-least-once; handlers must be idempotent.
-   Idempotency-key job submission, job listing/filtering/pagination, and
    queue configuration with cross-worker concurrency limits.
-   Project-scoped API-key authentication with hashed storage, rotation,
    revocation, PostgreSQL-enforced quotas, Redis rate limiting, and tenant
    isolation.
-   Go SDK (`sdk/`) and an OpenAPI 3.1 contract (`docs/openapi.yaml`).
-   UTC-only cron schedules with duplicate-safe occurrences, missed-interval
    coalescing, project quotas, and occurrence cleanup tied to job retention.
-   Prometheus metrics on separate internal listeners, bounded label values,
    structured logs, and request correlation IDs propagated through the
    outbox, Redis Streams, and worker execution.
-   Safe, bounded Redis Stream retention for acknowledged history.
-   PostgreSQL backup, manifest/checksum verification, and restore into a
    separate empty database (`relay-backup`), with recovery guidance for
    Redis, outbox, and pending jobs.
-   Multi-target non-root container images, a hardened production Compose
    example, strict production/staging configuration validation,
    PostgreSQL/Redis TLS support, trusted-proxy client-IP handling, and
    configurable HTTP/metrics timeouts.
-   CI covering formatting, vet, build, unit tests, PostgreSQL/Redis
    integration tests, race detection, migrations from an empty database,
    and `govulncheck`.
-   Release foundations: embedded binary version metadata with `--version`,
    digest-pinned base images, a non-publishing release verification
    workflow, changelog/release-notes templates, and this security policy.

### Changed

-   Development Compose publishes PostgreSQL and Redis on loopback only.
-   Redis transport construction now supports TLS and ACL credentials
    through explicit client options.
-   Documentation was expanded for deployment, backup/recovery, release
    engineering, staging operations, and clean-environment setup.

### Security

-   Strict production/staging validation requires verified PostgreSQL TLS,
    Redis TLS with authentication, private metrics listeners, and valid
    trusted-proxy configuration; invalid configuration fails fast with
    secret-safe errors.
-   Redis TLS verifies certificates (TLS 1.2 minimum, no skip-verify mode).
-   Forwarded client-IP headers are trusted only from explicitly configured
    proxies, with right-to-left parsing and malformed-header rejection.
-   Runtime images run as non-root with no Go toolchain, and hardened Compose
    uses read-only filesystems, dropped capabilities, `no-new-privileges`,
    private database/Redis ports, and resource limits.

### Upgrade notes

-   Apply migrations `00001` through `00010` before running this version.
-   Take and verify a backup before upgrading; migrations are forward-only in
    deployment, and application rollback does not imply schema rollback.
-   Production/staging now require TLS configuration for PostgreSQL and
    Redis; see `docs/DEPLOYMENT.md`.

### Known limitations

-   At-least-once delivery, not exactly-once execution.
-   Backup is daily logical backup only: no PITR, WAL archiving, encryption,
    or off-site transfer.
-   No dashboard yet.
-   No staging environment has been provisioned or accepted.

[Unreleased]: https://github.com/theakinwande/relay/compare/v0.1.0-rc.1...HEAD
[0.1.0-rc.1]: https://github.com/theakinwande/relay/releases/tag/v0.1.0-rc.1
