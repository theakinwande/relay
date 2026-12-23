# Staging Deployment and Operations Runbook

> **Status: proposed.** No staging environment has been provisioned. Nothing
> in this document has been executed against a real staging deployment; local
> disposable-dependency checks are called out separately. Provisioning,
> publishing images, DNS/TLS changes, and cloud spending require explicit
> approval.

This runbook preserves Relay's architecture: PostgreSQL is the durable source
of truth, Redis Streams is the delivery transport, and API, worker, and
scheduler are independent processes.

## 1. Minimal staging architecture

A single staging host running Docker Compose is sufficient for the first
controlled release. No cloud vendor, Kubernetes, or Terraform is required.

``` text
Internet / test clients
        | HTTPS 443
        v
   Reverse proxy (Caddy or nginx)  ---- 80 for ACME redirect only
        | http://api:8080 (edge network)
        v
   Relay API ------------------------+
        |                            |
   backend network (internal)        |
        |                            |
   +----+----------+-----------+     |
   |               |           |     |
 Worker         Scheduler   Prometheus
   |               |           |
   +------> PostgreSQL <-------+
   |               ^
   v               |
 Redis <-----------+
   |
 Backup timer (host) -> relay-backup -> backup directory
```

| Component | Instances | Notes |
| --- | --- | --- |
| Reverse proxy | 1 | TLS termination, only public listener (443; 80 redirect) |
| API | 1 | Internal `:8080`; published to the proxy network only |
| Worker | 1–2 | Outbox publisher, stream consumer, retries, recovery, retention |
| Scheduler | 1 | Duplicate-safe with more replicas |
| PostgreSQL | 1 | TLS enabled; durable source of truth |
| Redis | 1 | TLS + password/ACL; transport only, no persistence required |
| Prometheus | 1 | Scrapes private metrics; no public route |
| Backup | one-shot | Daily host timer starts a one-shot container; files copied off-host |

### Network boundaries

-   `edge`: reverse proxy and API only.
-   `backend` (`internal: true`): API, worker, scheduler, PostgreSQL, Redis,
    Prometheus, backup.
-   PostgreSQL, Redis, metrics, and the API container port are **never**
    published to the host or internet. Only the proxy publishes 80/443.
-   SSH access is restricted to administrators; no Docker socket is mounted
    into application containers.

### Dependencies

API → PostgreSQL, Redis. Worker → PostgreSQL, Redis. Scheduler → PostgreSQL
(jobs/outbox only; no direct Redis publish). Backup → PostgreSQL. Prometheus →
each metrics listener over the backend network.

Loopback-only metrics (`127.0.0.1:9090` inside a container) are not reachable
from another container. For staging, either scrape through a per-process
sidecar, or bind each listener to that container's specific private interface
address. Strict production/staging validation rejects wildcard binds such as
`0.0.0.0:9090`.

## 2. Persistent storage

| Path | Type | Purpose |
| --- | --- | --- |
| `relay_postgres_data` | named volume | Durable Relay state |
| `/srv/relay/backups` | host directory `0700` | Verified logical backups |
| `/srv/relay/prometheus` | named volume/host dir | Metrics history |
| `/srv/relay/certs` | host directory `0750` | Staging TLS material (private keys `0600`) |
| `/srv/relay/secrets` | host directory `0700` | Environment/secret files |

Redis intentionally has no durable volume: losing it does not lose accepted
jobs. PostgreSQL data must be backed up; the backup directory must be copied
off-host with encryption/access control.

## 3. Configuration and secret injection

Use a root-owned `0600` environment file (or Docker secrets) outside the Git
workspace; `.env*` files must never be committed. Required staging values:

-   `APP_ENV=production` (strict validation; staging and production share the
    same strict mode) or `APP_ENV=staging` for staging-specific behaviour.
-   `DATABASE_URL` with `sslmode=verify-full` (or `verify-ca`) plus
    `sslrootcert`; client certificate pair if PostgreSQL requires it.
-   `REDIS_ADDR`, `REDIS_TLS_ENABLED=true`, `REDIS_TLS_CA_FILE`,
    `REDIS_TLS_SERVER_NAME`, `REDIS_PASSWORD`, optional `REDIS_USERNAME`.
-   `RELAY_BOOTSTRAP_TOKEN` (≥16 chars; generate ≥32 random bytes).
-   `TRUSTED_PROXIES` set to the exact proxy container/host address or CIDR.
-   `METRICS_ADDR`, `WORKER_METRICS_ADDR`, `SCHEDULER_METRICS_ADDR` bound to
    private interfaces (or disabled where not scraped).
-   Tuning values from `.env.example` as needed.

Never reuse development credentials. Never place secrets in Compose
`command:` lines, image layers, logs, or shell history.

## 4. TLS

-   **Public**: reverse proxy certificate for the staging domain (ACME or an
    internal CA). Relay does not terminate client TLS.
-   **PostgreSQL**: server certificate/key on the database, CA mounted
    read-only into API/worker/scheduler/backup. Use `verify-full` with a SAN
    matching the host used in `DATABASE_URL`.
-   **Redis**: `tls-port`, certificate/key, CA; clients use
    `REDIS_TLS_ENABLED=true` and the CA. Minimum TLS 1.2 is enforced by Relay.
-   **Metrics**: no TLS is required because listeners bind private addresses;
    restrict them by network policy and never publish them.

Certificate renewal: renew at the proxy and reload it; restart PostgreSQL or
Redis only when their certificates change. After renewal, verify
`/readyz`, a worker job, the backup command, and `redis-cli --tls` from an
allowed network. Rotate the CA by trusting old and new CAs during overlap.

## 5. Health checks and restart policy

| Service | Check |
| --- | --- |
| API | `/healthz` liveness; `/readyz` PostgreSQL readiness |
| Worker | process supervision, heartbeat keys, metrics, logs |
| Scheduler | process supervision, metrics, logs |
| PostgreSQL | `pg_isready` |
| Redis | authenticated TLS `PING` |
| Proxy | HTTPS health path or 502-free `/healthz` |

Long-running services use `restart: unless-stopped`; the backup job uses
`restart: "no"`. Do not rely solely on Compose ordering: processes fail fast
and restart, and migrations run explicitly before rollout.

## 6. Deployment procedure (unverified until executed on staging)

1.  **Validate artifact identity.** Confirm the four image digests against
    `docs/RELEASE.md`/release notes, `docker image inspect`, and that each
    runtime binary reports the expected version with `--version`. For
    downloaded release artifacts, first run the independent consumer verifier
    (`scripts/verify_signed_release.py`) with the pinned Cosign `v3.1.7`
    binary and exact workflow identity/issuer from `docs/RELEASE.md`; do not
    deploy until checksums, OCI/SBOM/provenance binding, and all three Cosign
    bundles verify. Real GitHub-hosted keyless signing has no verified
    artifacts for the superseded `v0.1.0-rc.1` candidate; `v0.1.0-rc.2`
    signing evidence and registry publication are still pending and must be
    independently verified before deployment.
2.  **Verify configuration.** Render Compose (`docker compose config`), then
    start each process once; strict validation must pass. Do not print secret
    values.
3.  **Verify connectivity.** From the backend network:
    `pg_isready` with the TLS URL, and `redis-cli --tls --cacert ... ping`.
4.  **Take a pre-deployment backup.** Start the one-shot backup container on
    the backend network (PostgreSQL is not published) with `BACKUP_DIR`
    mounted from the persistent backup path, for example
    `docker compose --profile backup run --rm backup backup`.
5.  **Verify the backup.** Run `relay-backup verify <manifest>` in the same
    image; stop if it fails.
6.  **Apply migrations explicitly.** Run goose from a one-shot tool container
    attached to the backend network (or over an SSH tunnel)
    since PostgreSQL is not published: `goose -dir migrations postgres
    "$DATABASE_URL" status`, then `up`. Never run `down` automatically.
7.  **Deploy scheduler**, then **worker**, then **API** (proxy routing last).
    Wait for each to become healthy before the next.
8.  **Verify health and readiness.** `curl -fsS https://<staging>/healthz` and
    `/readyz`; check process logs for startup errors.
9.  **Smoke-test a job.** Provision a staging project/key, submit `noop`, and
    confirm `completed` plus a durable attempt.
10. **Verify schedules.** Create a short-interval schedule, confirm one
    occurrence/job/outbox event and worker completion, then pause it.
11. **Verify metrics.** Scrape API, worker, and scheduler listeners; confirm
    the `relay_` series and non-public binding.
12. **Monitor logs and errors** for at least one full retry/cleanup interval.

## 7. Migration safety and rollback

Migrations are forward-only in deployment. Application rollback does **not**
imply database rollback is safe.

-   Before migrating: verified backup and known current goose version.
-   Prefer additive/backward-compatible migrations so the previous binary can
    still run during a rolling deployment.
-   If a migration fails: do not point processes at the partially migrated
    database, do not automatically run destructive `down`, and do not copy a
    partially applied schema into a restore target.
-   Recover by restoring the last verified pre-deployment backup into a
    **new empty database**, validating it (`goose status`, representative
    queries), then repointing configuration. Follow
    `docs/BACKUP_RECOVERY.md`; the restore tool refuses non-empty targets.
-   If no migration was applied, redeploy the previous image digests.
-   Redis can be rebuilt empty: workers recreate the consumer group, the
    outbox publisher republishes unpublished events, and reconciliation
    redispatches stranded pending jobs. Duplicate execution is possible;
    handlers must remain idempotent.
-   Preserve the failed environment for diagnosis; never overwrite the
    damaged database or its backups.

## 8. Staging acceptance checklist

Status as of the release-readiness audit. "Local" means disposable
PostgreSQL/Redis on the audit host, not staging infrastructure.

| Area | Check | Status |
| --- | --- | --- |
| API | `/healthz`, `/readyz` | PASS (local disposable) |
| API | Authentication, invalid key 401 | PASS (local disposable) |
| API | Project isolation (404 across projects) | PASS (local disposable) |
| API | Rate limiting | PASS (automated tests) |
| API | Job submission/retrieval | PASS (local disposable) |
| Worker | Execution, durable attempt history | PASS (local disposable) |
| Worker | Retry/backoff, dead-letter, recovery | PASS (automated integration tests) |
| Worker | Graceful shutdown, Redis reconnect handling | PASS (automated tests) |
| Scheduler | Creation, occurrence generation, duplicate protection | PASS (automated integration tests; local disposable in a prior audit) |
| Scheduler | Graceful shutdown | PASS (prior local audit) |
| PostgreSQL | TLS verification | NOT RUN this audit (verified in Stage D); staging pending |
| Redis | TLS + ACL authentication | NOT RUN this audit (verified in Stage D); staging pending |
| PostgreSQL/Redis | Persistence and connectivity recovery | PASS (documented/tested recovery paths); staging pending |
| Observability | API/worker/scheduler metrics | PASS (automated tests); live staging pending |
| Observability | Correlation IDs and structured logs | PASS (integration tests) |
| Backup | Create, manifest/checksum verify | PASS (local disposable) |
| Backup | Restore into isolated empty database | PASS (local disposable) |
| Backup | Post-restore processing | PASS (integration test) |
| Deployment | Reverse proxy TLS, staging rollout | BLOCKED (no staging infrastructure) |
| Release | Release workflow build/verify/scan/keyless-sign configuration | PASS (locally tested with synthetic fixtures and stub Cosign; actionlint/shellcheck clean); `v0.1.0-rc.1` failed preflight; `v0.1.0-rc.2` hosted execution pending |
| Release | Independent signed-release consumer verifier and negative tests | PASS (local tests); real GitHub OIDC signature verification of `v0.1.0-rc.2` artifacts pending |
| Release | Tag, registry publish, GitHub Release | `v0.1.0-rc.1` immutable/superseded; `v0.1.0-rc.2` candidate; registry publish/GitHub Release BLOCKED (approval required; publishing workflow not implemented) |

A staging release is accepted only when all staging rows are PASS and the
results are recorded with image digests and timestamps.

## 9. Operational runbooks

These summarize first response. Detailed procedures live in
`docs/DEPLOYMENT.md` and `docs/BACKUP_RECOVERY.md`.

### API troubleshooting

Check `/healthz` (process) before `/readyz` (PostgreSQL). 503 on `/readyz`
usually means database connectivity/TLS or exhaustion; inspect API logs for
the server-side error, connection pool metrics, and PostgreSQL health. 401 is
an API-key problem (missing, invalid, revoked); 404 may be project isolation;
429 is rate limiting or quota (check `code` and `Retry-After`). Do not restart
dependencies blindly.

### Worker troubleshooting

Check process logs, heartbeat keys in Redis, queue depth, pending entries,
oldest pending age, and outbox backlog metrics. Common causes: Redis TLS/auth
failure, PostgreSQL lease/claim contention, handler timeouts, or a saturated
concurrency limit. Graceful restart with SIGTERM drains in-flight work; after
a crash, rely on visibility-timeout recovery. Never delete Redis pending
entries to "unstick" a job without recording the durable attempt state.

### Scheduler troubleshooting

Check `relay_scheduler_ticks_total{outcome="error"}`, occurrence failure
metrics, due schedules, and logs. A failing schedule stays due and records
`last_attempt_at`, rotating behind others; fix the cause (quota, validation,
database) rather than deleting occurrences. Multiple schedulers are safe; do
not manually insert occurrences or outbox events.

### Redis failure

Rebuild an empty Redis; Redis replacement does not lose accepted jobs.
Workers recreate the consumer group, the outbox publisher republishes
unpublished events, and reconciliation redispatches stranded pending jobs.
Expect possible duplicate execution (at-least-once). Replay of trimmed
acknowledged history is not possible; do not create replay groups expecting
it.

### PostgreSQL failure

Stop writers where possible. If the primary is unrecoverable, restore the
latest verified backup into a clean empty database (never over the source),
validate migration version and representative data, repoint `DATABASE_URL`,
restart scheduler/worker/API in that order, and confirm `/readyz` and a smoke
job. Writes after the backup timestamp are lost; restored active jobs may run
again.

### Secret rotation

-   API keys: rotate through the API (`/v1/auth/api-keys/{id}/rotate`).
-   Bootstrap token: replace the environment value and restart the API; old
    token stops working.
-   PostgreSQL/Redis credentials: create the new credential, update the
    protected environment file, restart processes in dependency order, then
    revoke the old credential. Verify health after each step.
-   Never log secret values; keep old credentials only during a bounded
    overlap window.

### TLS certificate renewal

Renew at the proxy and reload. For PostgreSQL/Redis, replace certificate/key,
restart the service, then restart clients. Verify `verify-full` readiness, a
worker job, backup, and Redis `PING` before removing the old CA trust.

### Incident response

1. Declare severity and an incident owner; stop writes if data is at risk.
2. Preserve logs, manifests, digests, and the failed database; do not destroy
    evidence or overwrite backups.
3. Take a fresh backup if the database is intact.
4. Recover using verified artifacts into clean targets; record every action.
5. Validate with health checks, smoke jobs, schedule processing, metrics, and
    log review.
6. Rotate exposed credentials; publish a post-incident review with timeline,
    impact, and follow-up tests.

## 10. What is tested versus recommended

Tested in this repository (see `docs/DEPLOYMENT.md` and
`docs/BACKUP_RECOVERY.md`): strict configuration, TLS-mode validation, Redis
TLS/ACL client support, trusted-proxy client IP handling, HTTP/metrics limits,
graceful shutdown, non-root read-only containers, Compose hardening, backup/
verify/restore, post-restore processing, and the non-publishing release
build/verify/Trivy scan/keyless-signing configuration plus the independent
signed-release consumer verifier (Python tests with synthetic OCI fixtures and
a stub Cosign binary).

Not implemented or not tested: actual staging infrastructure, reverse proxy
configuration, registry publication, verified GitHub-hosted release artifact
signing for `v0.1.0-rc.2` (the superseded `v0.1.0-rc.1` run failed preflight
without artifacts), automatic deployment/rollback, PITR/WAL archiving,
encrypted off-site backups, and load/failure testing at staging scale. Do not
treat this runbook as evidence that those exist.
