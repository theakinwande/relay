# Changelog

All notable changes to Relay are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[Semantic Versioning](https://semver.org/). Relay is pre-1.0: minor versions
may contain incompatible changes, documented in the release notes.

Release tags are not created by this file. Entries marked `unreleased` have
not been tagged or published.

## [Unreleased]

## [0.1.0-rc.2] - 2026-12-23

Second release candidate. `v0.1.0-rc.1` remains an immutable tag on commit
`9080ca82995de4c15158d957ee319ca726c2aee1`, but its exact-commit CI failed and
it is not release-ready; this candidate supersedes it. It has not been
published to a registry or deployed.

### Fixed

-   CI now selects PostgreSQL 16 client binaries from
    `/usr/lib/postgresql/16/bin` ahead of runner defaults and asserts that
    both `pg_dump` and `pg_restore` resolve there and report major version 16.
    This prevents a preinstalled PostgreSQL 18 client from emitting
    `transaction_timeout` against the PostgreSQL 16 service in the backup and
    restore integration tests.
-   Redis Stream retention now converts minimum age to an exclusive boundary
    at `(cutoff_ms + 1)-0`, so entries created in the cutoff millisecond are
    handled correctly. This fixes the same-millisecond false "no eligible
    entries" result for `MinAge=0` while preserving minimum-age semantics,
    consumer-group safety, bounded batches, atomicity, and cross-replica
    locking. Deterministic Redis Stream ID tests cover same-millisecond
    entries, exact minimum-age cutoffs, and cutoffs older than the stream
    clock.

### Added

-   Supply-chain release completion (release stage E): non-publishing release
    workflow separated into preflight, per-target build, independent
    verification, Trivy scan, and keyless signing jobs, with full-SHA action
    pins, minimal permissions (`id-token: write` only on the signing job), and
    artifact-based Cosign keyless signing of the exact verified OCI tar, raw
    SPDX SBOM, and raw post-processed provenance via GitHub Actions OIDC.
-   Independent signed-release consumer verifier (`scripts/verify_signed_release.py`)
    that fails closed on checksum/file-set errors, OCI/provenance/SBOM
    tampering or subject mismatch, wrong repository/commit/version/tag/target,
    wrong Cosign identity/issuer/version, or missing/modified signature bundles;
    backed by positive and negative Python tests with synthetic fixtures and a
    stub Cosign executable.
-   Release signing and binding reports (`<target>.signatures.json`,
    `<target>.binding.json`) plus deterministic release artifact assembly and
    `checksums.txt`.
-   Race-test hardening: metrics server startup/shutdown synchronization and a
    repeated lifecycle test under the race detector.

### Changed

-   Reproducible image builds: removed implicit `apk upgrade`, pinned the
    backup target's PostgreSQL 16 client package closure, added explicit
    pinned security upgrades for the pinned Alpine base (`busybox`,
    `busybox-binsh`, `ssl_client` `1.37.0-r24`; `libcrypto3`, `libssl3`
    `3.5.10-r0`), normalized `/etc/shadow` last-change fields, and documented
    the deliberate digest/package update process. Two-build experiments show
    stable image manifests, configs, layers, binaries, and SPDX SBOM
    statements; SLSA provenance still differs in BuildKit invocation metadata
    (documented, not stripped). Trivy v0.70.0 scans of all four fresh bound
    OCI artifacts report zero HIGH/CRITICAL findings.
-   Release workflow rejects non-annotated/ambiguous tags, requires exact
    `origin/main` reachability and successful CI for the tagged commit, and
    keeps build/scan/verify/sign bound to one built artifact with no registry
    publication or `contents: write`/`packages: write`.
-   `docs/RELEASE.md`, `docs/STAGING.md`, `docs/DEPLOYMENT.md`, `README.md`, and
    the release-notes template updated for signing verification, consumer
    commands, reproducibility evidence, and release-candidate status.
-   CI shell scripts cleaned up for `shellcheck`; workflows lint clean with
    `actionlint`.
-   Release-tooling Python tests close all file handles and treat
    `ResourceWarning` as an error in CI.

### Security

-   Release signing requires GitHub Actions OIDC environment consistency
    (repository, workflow ref, tag ref/name, commit SHA, issuer) and refuses to
    run outside GitHub Actions; no long-lived signing keys are used or stored.
-   Trivy v0.70.0 scans the exact verified OCI artifact, fails on fixable
    HIGH/CRITICAL findings, and uploads the scan report even on failure.
-   Independent verification requires pinned Cosign v3.1.7, exact certificate
    identity `https://github.com/theakinwande/relay/.github/workflows/release.yml@refs/tags/v<version>`,
    and exact OIDC issuer `https://token.actions.githubusercontent.com`.

### Known limitations

-   Real GitHub-hosted workflow execution and keyless signing evidence must be
    obtained from the GitHub Actions run for the exact immutable tag and
    independently verified; local tests use synthetic fixtures and stub
    signatures, not real keyless signatures.
-   BuildKit provenance/OCI archive bytes are not fully reproducible because
    BuildKit embeds invocation timestamps/IDs and LLB step digests; image
    content and SPDX SBOM statements are stable in measured two-build runs.
-   Builds use a pinned Alpine 3.22 base and pinned packages; security updates
    require deliberate digest/package pin updates and rebuild/reverification.

## [0.1.0-rc.1] - 2026-12-22

First controlled release candidate. Tagged as `v0.1.0-rc.1` on commit
`9080ca82995de4c15158d957ee319ca726c2aee1`; its exact-commit CI and release
workflow preflight failed, so it was never published or deployed and is
superseded by `0.1.0-rc.2`.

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
-   Apache License 2.0 (`LICENSE`) with the copyright notice in `NOTICE`.

### Changed

-   Development Compose publishes PostgreSQL and Redis on loopback only.
-   Redis transport construction now supports TLS and ACL credentials
    through explicit client options.
-   Runtime images use digest-pinned Alpine 3.22 with deterministic pinned
    runtime/package inputs (no implicit `apk upgrade`), and the backup image is
    client-only (PostgreSQL 16 `pg_dump`/`pg_restore` without the server or
    `gosu`).
-   Release verification builds each image once and scans the exact OCI
    artifact, recording index, manifest, config, layer, and attestation
    digests plus artifact checksums.
-   Release attestations are post-processed to carry the image subject and a
    BuildKit builder identity, and exported SBOM/provenance files preserve the
    original OCI statement bytes.
-   Go 1.26.12 is enforced by `scripts/check-go-version.sh` in Make targets
    and CI, and Trivy is pinned explicitly for release scanning.
-   CI and the Docker builder are pinned to Go 1.26.12.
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

[Unreleased]: https://github.com/theakinwande/relay/compare/v0.1.0-rc.2...HEAD
[0.1.0-rc.2]: https://github.com/theakinwande/relay/releases/tag/v0.1.0-rc.2
[0.1.0-rc.1]: https://github.com/theakinwande/relay/releases/tag/v0.1.0-rc.1
