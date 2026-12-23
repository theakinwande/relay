# Relay Production Deployment and Security Runbook

This runbook documents the hardened deployment controls implemented for Relay
and the operational procedures expected of an operator. Relay is still a
single-region, self-managed deployment: it does not include a bundled reverse
proxy, Kubernetes manifests, Terraform, or a mandatory cloud provider.

## 1. Topology

```text
Clients / Go SDK
      | HTTPS (TLS terminated at operator reverse proxy)
      v
Reverse proxy  --- only public listener (443) --->  Relay API :8080
                                                        |  |
                     private network (no host DB/Redis ports)
                       |                                |
                       v                                v
               PostgreSQL :5432 (TLS)            Redis :6379 (TLS + auth)
                       ^                                ^
                       |                                |
              +--------+---------+              +-------+--------+
              | Worker (N)       |------------->| Redis Streams  |
              | Scheduler (N)    |              +----------------+
              | relay-backup     |
              +------------------+
```

Processes:

-   **API**: public HTTP API on `APP_PORT` (`8080`), listens on all interfaces
    inside its container/host namespace. Publish only this port to the reverse
    proxy; never publish PostgreSQL `5432`, Redis `6379`, or metrics ports.
-   **Worker**: outbox publisher, Redis Streams consumer, execution, retry,
    recovery, cleanup, and stream retention. Scale horizontally; at-least-once
    delivery means handlers must be idempotent.
-   **Scheduler**: claims due schedules with `FOR UPDATE SKIP LOCKED`, creates
    occurrences/jobs/outbox rows atomically, and never publishes to Redis.
    Multiple schedulers are safe and may be restarted independently.
-   **PostgreSQL**: durable source of truth. Back it up with `relay-backup`.
-   **Redis**: transport only. An empty Redis is recoverable from PostgreSQL
    outbox and pending-job reconciliation; do not treat it as durable state.
-   **Metrics**: per-process Prometheus listeners bound to loopback by default.
    They are not mounted on the public API router. Keep them off public
    networks or scrape through an internal sidecar/private interface.
-   **Reverse proxy**: operator-provided TLS termination and optional access
    logging. Relay itself does not terminate client TLS.

## 2. Security boundaries and implemented controls

### Configuration and secrets

`APP_ENV=production` and `APP_ENV=staging` are strict modes. Startup fails fast
on invalid configuration. In strict mode:

-   `DATABASE_URL` must use `postgres://` or `postgresql://` and must set
    `sslmode=verify-ca` or `sslmode=verify-full` (certificate verification;
    `disable`, `allow`, `prefer`, and `require` are rejected).
    `sslcert`/`sslkey` must be supplied as a pair when used.
-   `REDIS_TLS_ENABLED=true` and a non-empty `REDIS_PASSWORD` are required.
    `REDIS_USERNAME` is optional for Redis ACL users. Any `REDIS_TLS_*` setting
    while TLS is disabled is rejected.
-   Metrics addresses may not use wildcard binds such as `:9090`,
    `0.0.0.0:9090`, or `[::]:9090`; loopback or a specific private address is
    required. Empty disables that listener.
-   `TRUSTED_PROXIES` entries must be valid IP addresses or CIDRs.
-   Development `.env` file auto-loading is disabled for `test`, `staging`,
    and `production`; only process environment or orchestrator-injected
    secrets are used when `APP_ENV` is not unset/`development`.
-   Invalid values fail startup with generic errors; passwords and tokens are
    never echoed or logged. `RELAY_BOOTSTRAP_TOKEN`, when set, must be at
    least 16 printable/random characters; generate at least 32 random bytes
    and inject it from a secret store.

Local development defaults remain in `.env.example` (`sslmode=disable`, plain
Redis, loopback metrics). Do not reuse the Compose development credentials or
`sslmode=disable` in staging or production.

Secret handling recommendations:

-   Prefer an orchestrator secret mechanism or a root-owned, mode `0600`
    environment file outside the Git workspace. The repository `.gitignore` and
    `.dockerignore` exclude `.env*`, TLS keys, backup artifacts, and local
    binaries.
-   Inject secrets at runtime; never bake them into images, command logs, or
    source. The production Compose example uses environment variables for
    demonstration; replace with Docker secrets or your platform's secret store
    where available.
-   Rotate database, Redis, and bootstrap credentials deliberately; only API
    keys support in-place rotation through the API.

### PostgreSQL TLS

Relay's PostgreSQL driver (`pgx`) and the backup tooling accept standard
libpq query parameters through `DATABASE_URL`:

```text
postgres://relay:<secret>@db.internal:5432/relay?sslmode=verify-full&sslrootcert=/run/certs/postgres-ca.crt
```

-   Use `sslmode=verify-full` (recommended) so both certificate chain and host
    name are verified, or `sslmode=verify-ca` where host verification is
    intentionally handled separately.
-   Mount CA/certificate/key files read-only with restrictive host permissions.
    For client authentication supply both `sslcert` and `sslkey` paths that the
    process user can read.
-   Never recommend or deploy `sslmode=disable` in production. Local Compose is
    the only place it belongs.

### Redis TLS and authentication

Redis transport supports verified TLS and ACL username/password auth:

-   `REDIS_TLS_ENABLED=true` enables TLS with minimum TLS 1.2 and certificate
    verification. There is no insecure skip-verify option.
-   `REDIS_TLS_CA_FILE` adds a private CA to the system trust roots.
    `REDIS_TLS_CERT_FILE` and `REDIS_TLS_KEY_FILE` enable mutual TLS when both
    are set. `REDIS_TLS_SERVER_NAME` overrides the certificate host name when
    the connect address differs from the certificate SAN.
-   `REDIS_USERNAME` selects a Redis ACL user (empty uses Redis's default
    user); `REDIS_PASSWORD` supplies authentication and is sent only in the
    Redis AUTH/HELLO handshake, never in error messages or logs.
-   Redis itself must be configured with `tls-port`, `tls-cert-file`,
    `tls-key-file`, `tls-ca-cert-file`, and `requirepass`/ACL users. The
    production Compose example shows one configuration; it intentionally does
    not publish port `6379` to the host.

### Trusted proxies and client IP

The per-IP rate limiter uses `clientIP` in `internal/http/clientip.go`:

-   If the direct peer (`RemoteAddr`) is **not** in `TRUSTED_PROXIES`,
    `X-Forwarded-For` and `X-Real-IP` are ignored entirely. A direct client
    cannot spoof its rate-limit identity.
-   Only a trusted peer may supply forwarding headers. `X-Forwarded-For` is
    parsed right-to-left; trusted proxy hops are skipped and the first
    untrusted address is the client. This prevents a client-supplied prefix
    from being trusted when a trusted proxy appends the observed address.
-   If every hop is trusted, the leftmost address is used. If `X-Forwarded-For`
    has any malformed/empty entry, the header is rejected as a whole and the
    direct peer address is used; malformed `X-Real-IP` also falls back to the
    peer. IPv4, IPv6, and IPv4-mapped IPv6 are canonicalized; zone identifiers
    and malformed remote addresses are rejected (`unknown` bucket, never raw
    attacker text).
-   Empty `TRUSTED_PROXIES` trusts no proxy (safe default). Configure the exact
    reverse proxy addresses/CIDRs, not broad public ranges, and ensure the
    proxy overwrites or strips untrusted client forwarding headers before
    forwarding. The proxy must be the only route to the API port.

Rate-limit buckets remain bounded by canonical client IP or project ID; raw
forwarded strings never become Redis keys or metric labels.

### HTTP and process lifecycle

-   API HTTP server limits are configurable: `HTTP_READ_HEADER_TIMEOUT`
    (5s), `HTTP_READ_TIMEOUT` (15s), `HTTP_WRITE_TIMEOUT` (15s),
    `HTTP_IDLE_TIMEOUT` (60s), `HTTP_MAX_HEADER_BYTES` (1 MiB), plus the
    existing 1 MiB request body limit. All are validated positive/bounded at
    startup.
-   Metrics listeners use read-header/read/write/idle timeouts and a small
    header limit; bind failures still fail process startup.
-   On `SIGTERM`/`SIGINT`, the API stops accepting requests and drains with
    `SHUTDOWN_TIMEOUT`, then closes PostgreSQL and Redis clients and shuts down
    its metrics listener. Worker cancellation stops polling, drains in-flight
    handlers up to `SHUTDOWN_TIMEOUT`, cancels only on timeout, and never
    acknowledges a message before its outcome is durably recorded. The outbox
    publisher stops with the worker context. The scheduler finishes/rolls back
    any active transaction and stops; PostgreSQL is closed on exit.
-   Go runtime PID 1 is avoided by using exec-form image entrypoints; signals
    reach the Go process directly.

### Health and readiness

-   `GET /healthz` is a cheap liveness check (process alive, no dependency
    calls). Use it for container/process liveness and restart decisions.
-   `GET /readyz` performs a bounded (2s) PostgreSQL ping. Readiness requires
    PostgreSQL only because the API can accept durable jobs through the
    transactional outbox even when Redis/worker processes are temporarily
    unavailable; Redis rate limiting fails open. On failure it returns
    `503` with body `NOT READY` and logs the internal error server-side without
    exposing details to clients.
-   Workers/schedulers fail fast at startup if PostgreSQL (and Redis for the
    worker) is unreachable and rely on restart policy/operator restart; they
    do not expose an HTTP readiness endpoint. Use process supervision and
    metrics/logs for them.
-   Container startup must not depend solely on Compose ordering: services
    fail fast and restart, Compose health dependencies wait for dependencies
    where configured, and migrations are run explicitly before rolling the API.

## 3. Container architecture and hardening

One multi-stage, multi-target `Dockerfile` builds static Go binaries and four
runtime targets:

| Target | Runtime base | Purpose | Writable paths |
| --- | --- | --- | --- |
| `api` (default) | Alpine 3.22 + CA certs | API + healthcheck | read-only-compatible; `/tmp` if mounted |
| `worker` | Alpine 3.22 + CA certs | worker + outbox publisher | read-only-compatible; `/tmp` if mounted |
| `scheduler` | Alpine 3.22 + CA certs | recurring scheduler | read-only-compatible; `/tmp` if mounted |
| `backup` | Alpine 3.22 + PostgreSQL 16 client tools | one-shot `relay-backup` | `/backups` volume + `/tmp` |

All runtime targets run as non-root user `relay` (UID/GID `10001`), contain no
Go toolchain or build dependencies, use exec-form entrypoints for signal
forwarding, and set an explicit workdir. The API image has a Docker healthcheck
against `/healthz`. `.dockerignore` excludes Git metadata, environment files,
TLS keys/certificates, backups, logs, test files, docs, and local binaries.

The production Compose example (`docker-compose.prod.yml`) applies:

-   `read_only: true` root filesystems with explicit `tmpfs` for `/tmp` and
    database/Redis runtime directories; named volume only for PostgreSQL data;
-   `cap_drop: [ALL]` on Relay services (and PostgreSQL/Redis with only the
    capabilities their entrypoints require), `no-new-privileges`, no privileged
    containers, and no Docker socket mounts;
-   resource limits (`mem_limit`/`cpus`) and `restart: unless-stopped` for
    long-running processes, `restart: "no"` for the one-shot backup profile;
-   no published PostgreSQL or Redis ports; API published only on loopback for
    a host reverse proxy; metrics loopback-only inside each container;
-   TLS CA files mounted read-only into Relay services, server keys only into
    PostgreSQL/Redis;
-   a `backup` service behind the `backup` profile with a dedicated backup
    directory volume.

Development `docker-compose.yml` remains separate: it publishes PostgreSQL and
Redis on `127.0.0.1` only, uses development credentials, and is intended for
`go run` workflows.

Build/inspect locally:

```bash
docker build --target api -t relay-api:local .
docker build --target worker -t relay-worker:local .
docker build --target scheduler -t relay-scheduler:local .
docker build --target backup -t relay-backup:local .
docker compose -f docker-compose.prod.yml config   # with required env vars set
```

Production Compose variables include `POSTGRES_USER`, `POSTGRES_PASSWORD`,
`POSTGRES_DB`, `POSTGRES_TLS_DIR`, `POSTGRES_CA_FILE`, `REDIS_PASSWORD`,
`REDIS_TLS_DIR`, `REDIS_CA_FILE`, `REDIS_TLS_SERVER_NAME`, `DATABASE_URL`,
`RELAY_BOOTSTRAP_TOKEN`, `TRUSTED_PROXIES`, `BACKUP_HOST_DIR`, and optional
tuning variables. `DATABASE_URL` in the production Compose example must use
`sslrootcert=/run/certs/postgres-ca.crt`. TLS private keys must be readable by
the PostgreSQL/Redis container users (restrictive permissions per their
images) and CA files readable by UID `10001`.

## 4. Deployment procedures

### First deployment

1.  Provision PostgreSQL and Redis inside a private network. Enable PostgreSQL
    TLS with a certificate matching the hostname clients use (`verify-full`);
    enable Redis TLS and authentication (password/ACL user).
2.  Generate/inject secrets: database URL/password, Redis username/password,
    and a long random `RELAY_BOOTSTRAP_TOKEN`. Place them in a protected
    environment file or orchestrator secret store; never commit them.
3.  Build/publish the four images from the same commit/tag. Keep the
    `relay-backup` image at PostgreSQL server major version 16 client tools.
    Before deploying, verify downloaded release artifacts with
    `scripts/verify_signed_release.py` and the pinned Cosign `v3.1.7` binary
    as described under "Release artifact and signature verification" below.
    Registry publishing and GitHub-hosted signing are not yet approved or
    executed for `v0.1.0-rc.2`; the superseded `v0.1.0-rc.1` workflow run
    failed preflight without producing signed artifacts.
4.  Configure `TRUSTED_PROXIES` to the exact reverse-proxy IP/CIDR. Terminate
    client TLS at the reverse proxy and forward only to the API port with
    `X-Forwarded-For` overwritten/sanitized for external clients.
5.  Validate configuration fail-fast before rollout (each process fails
    immediately on invalid config):
    ```bash
    # Run API/worker/scheduler with production env; check startup logs and health.
    # Example API smoke check from the API host/container network:
    curl -fsS http://127.0.0.1:8080/healthz
    curl -fsS http://127.0.0.1:8080/readyz
    ```
    Invalid production settings (e.g. missing PostgreSQL verification or Redis
    TLS) exit non-zero before serving traffic.
6.  Run migrations once with Goose using the production `DATABASE_URL` (from an
    operator host/one-shot job that has the CA file):
    ```bash
    goose -dir migrations postgres "$DATABASE_URL" up
    goose -dir migrations postgres "$DATABASE_URL" status
    ```
    Verify no `Pending` migrations remain. Do not run `goose down` as an
    automatic deployment rollback step.
7.  Start scheduler, worker(s), and API. Confirm API `/readyz`, worker
    heartbeats, outbox backlog drains, and scheduler metrics/logs. Provision the
    first project/API key through `/v1/admin/*` with the bootstrap token, then
    store the returned key securely.
8.  Schedule verified backups (see Backup and recovery) and confirm files are
    copied off the database host.

### Release artifact and signature verification

The non-publishing release workflow (`.github/workflows/release.yml`) is
configured to build once per target, verify OCI/provenance/SBOM binding, scan
with Trivy v0.70.0 (`HIGH,CRITICAL` fail on fixable findings), and keyless-sign
the exact OCI tar, raw SBOM, and raw provenance bytes using GitHub Actions OIDC
and Cosign `v3.1.7`. No registry publication or GitHub Release is performed.
The workflow has been statically validated locally and its Python
signer/verifier tested with synthetic fixtures and a stub Cosign. The
`v0.1.0-rc.1` workflow run failed preflight because exact-commit CI failed
and produced no signed artifacts; `v0.1.0-rc.2` supersedes it with the fixes
and must be independently verified after its workflow run. No registry
publication or GitHub Release is performed.

For a downloaded `release-<target>-<version>` directory, verify before
deploying:

```bash
python3 scripts/verify_signed_release.py \
  --release-dir release-<target>-<version> \
  --target <target> \
  --version <version> \
  --commit <full-40-hex-commit> \
  --build-date <commit-date-RFC3339> \
  --repository theakinwande/relay \
  --tag v<version> \
  --platform linux/amd64 \
  --cosign /path/to/cosign-v3.1.7
```

The verifier fails closed unless checksums, exact file set, OCI/provenance/SBOM
binding and source repository, expected certificate identity
(`https://github.com/theakinwande/relay/.github/workflows/release.yml@refs/tags/v<version>`),
OIDC issuer (`https://token.actions.githubusercontent.com`), pinned Cosign
version, and all three Sigstore bundles verify. Production verification needs
network access to Sigstore trust/transparency services unless a trusted root is
provided/cached. Deploy only immutable image digests that match the verified
release metadata and release notes; never deploy a floating tag.

### Configuration validation and troubleshooting startup

Common fail-fast startup errors and fixes:

-   `DATABASE_URL ... sslmode=verify-ca or sslmode=verify-full`: add verified
    TLS mode and CA path; ensure host name matches certificate for
    `verify-full`.
-   `REDIS_TLS_ENABLED must be true` / `REDIS_PASSWORD is required`: enable
    Redis TLS and inject credentials; check `REDIS_TLS_CA_FILE` exists and is
    readable by UID `10001`; confirm Redis certificate SAN matches
    `REDIS_ADDR` host or `REDIS_TLS_SERVER_NAME`.
-   `invalid ... wildcard bind address`: set metrics listeners to loopback or
    a specific private address, or empty to disable.
-   `DATABASE_URL is required` in production: `.env` files are intentionally
    not loaded when `APP_ENV` is anything other than unset/`development`;
    inject environment variables or orchestrator secrets.
-   Process exits immediately after dependency outage: expected fail-fast
    behavior; restore dependency and rely on restart policy, then check
    `/readyz` for the API. Avoid racing migrations with API startup.

### Migrations and rolling API deployment

-   Apply migrations before new binaries are ready when schema changes are
    additive/backward-compatible; verify with `goose status`.
-   Rolling API steps: deploy new API instance(s), wait for `/readyz` `200`,
    shift reverse-proxy traffic, then stop old instances gracefully (allow
    `SHUTDOWN_TIMEOUT`). API instances are stateless and share PostgreSQL/
    Redis.
-   If a deployment fails before migrations, roll back images by tag. If a
    migration was applied, do not assume old binaries can run against the new
    schema or automatically run destructive `down` migrations: pause traffic,
    assess compatibility, and prefer a forward fix or restore the database
    from a verified backup into a clean target using the documented recovery
    procedure. Never automatically run destructive database rollback.

### Worker restart and scaling

-   Scale workers horizontally as needed; queue concurrency limits are
    enforced in PostgreSQL claim transactions. Size total database connections
    across all processes.
-   Restart/stop workers gracefully: send `SIGTERM`/compose stop, let in-flight
    handlers drain up to `SHUTDOWN_TIMEOUT`; interrupted processing is
    recovered by PostgreSQL lease expiry and Redis pending-message recovery.
    Messages are not acknowledged before durable outcome persistence, and
    handlers must remain idempotent (at-least-once).
-   Changing handler code requires restarting workers with the new image. Do
    not kill workers with `SIGKILL` unless recovery is acceptable; stale jobs
    will be retried after `WORKER_VISIBILITY_TIMEOUT`/recovery interval.

### Scheduler deployment and scaling

-   Deploy one or more scheduler instances; `FOR UPDATE SKIP LOCKED` and
    unique occurrence constraints make concurrent instances duplicate-safe.
-   Restarting mid-tick rolls back any uncommitted transaction; due schedules
    are retried. Missed intervals are coalesced, not backfilled. Prefer
    graceful `SIGTERM` and avoid overlapping image versions with changed cron
    semantics without checking schedule rows.

### Backup and restore operations

Follow [Backup and Recovery](BACKUP_RECOVERY.md) for the full procedure. Minimum
production routine:

1.  Run `relay-backup backup` once daily (or per RPO) with `BACKUP_DIR` on a
    dedicated `0700` directory and verified TLS `DATABASE_URL`; copy archives
    and manifests off the database host with encryption/access controls.
2.  Periodically run `relay-backup verify` against copied manifests and test
    `restore` into a clean target database (and exercise Redis/outbox recovery).
3.  Restore only into a verified empty target with matching database name;
    update configuration to the restored database, rebuild Redis transport if
    needed, and remember at-least-once semantics may re-execute jobs from a
    pre-backup state.

### Rollback and health checks

-   Health/readiness: use `/healthz` for liveness, `/readyz` for API readiness
    before routing traffic. `503 NOT READY` means the API cannot reach
    PostgreSQL; do not route traffic to that instance. Check dependency
    connectivity/TLS rather than restarting dependencies blindly.
-   Application rollback: redeploy the previous reviewed image tag and config
    (matching schema). Roll back configuration changes separately and verify
    strict validation at startup.
-   Database rollback: never automatic/destructive. Use verified backup
    restore into a clean target per `docs/BACKUP_RECOVERY.md`; retain current
    data if possible and change application configuration only after validation.
-   Worker/scheduler rollback is an image restart at the previous tag; existing
    jobs/schedules remain in PostgreSQL and are recovered normally.

## 5. Invariants to preserve

-   PostgreSQL is the durable source of truth; Redis Streams is transport only.
-   Delivery/execution is at-least-once; handlers must tolerate duplicates.
-   Transactional outbox prevents database/Redis publication inconsistencies.
-   Worker restart/crash is safe: stale leases and pending messages recover;
    ack happens only after durable outcome persistence; scheduler occurrences
    are duplicate-safe.
-   Never automatically roll back database schema/data destructively.
-   Only the API port is public; PostgreSQL, Redis, and metrics remain private,
    with TLS for database/Redis transport and verified credentials.

## 6. Verified controls versus operator recommendations

Implemented and tested in this repository:

-   Strict production/staging configuration validation, secret-safe errors,
    Redis TLS config loading/verification, PostgreSQL TLS-mode validation,
    trusted-proxy client-IP parsing/tests, HTTP/metrics timeouts, graceful
    shutdown behavior, API liveness/readiness, multi-target non-root Docker
    images, hardened production Compose example, and deployment/backup docs.
-   Non-publishing release workflow configuration (build/verify/Trivy
    scan/keyless-sign stages), independent signed-release consumer verifier,
    OCI/SBOM/provenance binding and negative tests (locally tested with
    synthetic fixtures and stub Cosign; real GitHub-hosted OIDC signing and
    registry publication pending approval/execution).
-   Digest-pinned base images and pinned backup package closure with
    `SOURCE_DATE_EPOCH`/`rewrite-timestamp=true` reproducibility controls;
    locally measured two-build experiments show identical image manifests,
    configs, layers, binaries, and SPDX SBOM statements, while BuildKit
    provenance still contains non-deterministic invocation metadata.

Operator responsibilities / not implemented inside Relay:

-   Provisioning and rotating a TLS-terminating reverse proxy and certificates;
    Relay does not terminate client HTTPS or enforce TLS on `APP_PORT`.
-   PostgreSQL/Redis TLS server certificate generation, private-key permissions,
    firewall/network segregation, and secret-store integration.
-   External backup scheduling, encryption, off-site copies, retention, and
    RPO/PITR guarantees beyond the backup-only workflow in
    `docs/BACKUP_RECOVERY.md`.
-   Metrics scraping infrastructure/reverse-proxy access controls and host
    hardening/OS patching.
-   Automatic database schema rollback (intentionally disallowed).
