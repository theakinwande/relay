# PostgreSQL Backup and Recovery Runbook

PostgreSQL is Relay's durable source of truth for projects, API keys, queues,
jobs, attempts, schedules, occurrences, and transactional outbox events.
Redis Streams is transport only. This runbook documents the implemented
backup-only workflow and the production practices that remain the operator's
responsibility.

## Current recovery objectives

These are initial targets, not production guarantees:

-   **RPO: 24 hours** when an external scheduler runs a verified backup once
    per day and the resulting files are stored durably off the database host.
-   **RTO: 60 minutes** for a small-instance recovery exercise into a clean
    PostgreSQL instance, including verification, restore, configuration
    update, and Redis transport recovery. Measure the target on the deployment
    environment before relying on it.
-   **Backup mode:** daily logical backup using PostgreSQL custom-format
    `pg_dump` archives. This is **backup-only**, not point-in-time recovery.
-   **Not implemented:** WAL archiving, continuous archiving, streaming
    replication, automatic retention deletion, encrypted backup files,
    off-site transfer, and PITR. Do not describe this workflow as PITR.
    Production continuous backup or managed PITR requires an additional
    approved design and tests.

A restore rewinds PostgreSQL to the backup timestamp. Writes committed after
that timestamp are lost. External side effects performed after the backup can
be repeated when restored jobs execute again because Relay provides
at-least-once delivery, not exactly-once execution.

## Tool and database requirements

-   `pg_dump` and `pg_restore` must be installed in `PATH` for the active
    Relay PostgreSQL major version. Example: use PostgreSQL 16 client tools
    with the PostgreSQL 16 service. A newer `pg_dump` can emit settings that an
    older server rejects during restore; do not assume tool/server major
    compatibility without testing.
-   `pg_dump` must be able to connect with `SELECT` access to the Relay
    database objects. Restores need a login role that can connect and create
    objects in the target database.
-   The backup directory must be writable by the backup process and private to
    its owner (for example mode `0700`). Do not use a public or web-served
    directory. The tool rejects symlink directories and group/world-accessible
    directories.
-   The backup destination must be on durable storage. Local disk alone is not
    disaster recovery if the host is lost.
-   Backups contain sensitive state, including API-key hashes and job
    payloads. Apply storage access controls, encryption at rest, and off-site
    transport controls appropriate for production. The tool itself does not
    encrypt files.

## Configuration and manual backup

The standalone command is one-shot and is not started by the API, worker, or
scheduler:

``` bash
make build-backup
export DATABASE_URL='postgres://relay:<password>@localhost:5432/relay?sslmode=disable' # local development only
export BACKUP_DIR='/var/backups/relay'
mkdir -p "$BACKUP_DIR"
chmod 700 "$BACKUP_DIR"
bin/relay-backup backup
```

For staging/production use verified TLS, for example
`?sslmode=verify-full&sslrootcert=/run/certs/postgres-ca.crt`; never use
`sslmode=disable` outside local development. See
[Deployment and Security](DEPLOYMENT.md) for TLS/secret handling.

`relay-backup backup` reads:

| Variable | Required | Purpose |
| --- | --- | --- |
| `DATABASE_URL` | Yes | Source PostgreSQL URL |
| `BACKUP_DIR` | Yes | Private directory for archive and manifest |

Passwords are supplied through the URL and then passed to child tools using
libpq environment variables (`PGPASSWORD`, `PGHOST`, etc.). They are not
placed in `pg_dump` arguments or manifest files. Error messages redact the
database URL and password.

The command writes:

-   `relay-<UTC timestamp>.dump` — custom-format archive.
-   `<archive>.manifest.json` — integrity and provenance metadata.

The timestamp uses UTC with nanoseconds to avoid collisions. Files are written
as private temporary files (`0600`), synced, and published with exclusive
hard-link operations so a failed dump cannot appear as a successful backup.
Existing backup names are never overwritten. On failure, temporary artifacts
are removed and the command exits non-zero.

A successful run prints JSON containing the backup path, manifest path, and
manifest fields. Keep stdout logs free of credentials.

### Scheduling

Run the command from an external scheduler (cron, systemd timer, or an
approved CI job) that injects secrets from a protected environment or secret
manager. Do not put a password directly in a crontab command line or shell
history. For example, with a root-readable environment file:

``` cron
17 2 * * * /opt/relay/bin/relay-backup backup >>/var/log/relay-backup.log 2>&1
```

The environment file must be mode `0600` and the scheduler must load it
without logging secrets. This repository does not add an always-running
backup process. If a scheduled GitHub Actions backup is introduced later, it
must use repository/environment secrets and upload to encrypted, access-
controlled storage; it must never upload database dumps as ordinary build
artifacts.

### Retention

The tool does **not** delete old backups. Define and document a retention
policy externally. A safe starting point is to keep multiple verified
generations (for example daily backups for 7 days, weekly for 4 weeks) and
remove a backup only after a newer backup has been verified and retained
elsewhere.

## Manifest and verification

Example manifest:

``` json
{
  "manifest_version": 1,
  "backup_timestamp": "2026-12-22T02:17:03.123456789Z",
  "database_name": "relay",
  "postgresql_version": "16.16",
  "backup_file": "relay-20261222T021703.123456789Z.dump",
  "backup_size_bytes": 123456,
  "backup_sha256": "<64 lowercase hex characters>",
  "backup_format": "custom",
  "pg_dump_version": "pg_dump (PostgreSQL) 16.16"
}
```

The manifest contains no connection URL, username, or password.

Verify a backup before relying on it:

``` bash
bin/relay-backup verify /var/backups/relay/relay-<timestamp>.dump.manifest.json
# or:
BACKUP_MANIFEST=/var/backups/relay/relay-<timestamp>.dump.manifest.json \
  bin/relay-backup verify
```

Verification rejects malformed, unknown-field, non-UTC, path-traversal, or
unsupported manifests. It checks that the archive is a regular non-symlink
file, has the manifest size, is non-empty, matches the SHA-256 digest, and
that `pg_restore --list` parses an archive with its expected header and at
least one TOC entry. Verification never connects to or modifies any database.

Identify an incomplete or damaged backup when:

-   the manifest is missing, unreadable, malformed, or fails schema checks;
-   the archive file is missing, truncated, or a different size;
-   the checksum does not match;
-   `pg_restore --list` fails, reports no entries, or the archive is corrupt;
    or
-   a backup process exits non-zero or leaves temporary files instead of a
    manifest.

Do not restore from a failed verification. Keep the previous verified
generation until a replacement has been verified and copied off-host.

## Restore procedure

Restore only into a newly created, empty target database. The tool never
drops, cleans, or overwrites a database and refuses a non-empty target
(including the source database).

1.  Select a verified backup and stop application writes or point new
    instances at maintenance mode as appropriate for the incident.
2.  Create an explicitly named empty target database owned by the Relay
    application role. Do not reuse the damaged source database.
3.  Export the target configuration. The database name in
    `RESTORE_DATABASE_NAME` must match the database in
    `RESTORE_DATABASE_URL`.

    ``` bash
    export RESTORE_DATABASE_URL='postgres://relay:<password>@db-host:5432/relay_restored?sslmode=verify-full&sslrootcert=/run/certs/postgres-ca.crt'
    export RESTORE_DATABASE_NAME='relay_restored'
    bin/relay-backup restore \
      /var/backups/relay/relay-<timestamp>.dump.manifest.json
    ```

4.  The command verifies the manifest, size, checksum, and archive before
    connecting to the target. It confirms the target name and that no user
    objects exist there. It then runs `pg_restore` with `--no-owner`,
    `--no-privileges`, `--single-transaction`, `--exit-on-error`, and
    `--no-password`. A failure rolls back the restore transaction.
5.  Current Relay migrations do not install PostgreSQL extensions. If a future
    backup contains extensions, install the required extension packages on
    the target server first. Ownership is intentionally normalized to the
    restoring role and database grants are not copied; grant access to the
    Relay role deliberately.
6.  Confirm the restored schema is at the expected migration version with
    `goose -dir migrations postgres "$RESTORE_DATABASE_URL" status`. Do not
    hand-edit schema objects. If the backup predates required migrations,
    apply the remaining migrations with goose after validating compatibility.
7.  Run application read checks and start Relay processes pointing at the
    restored database.

`RestoreBackup` verifies only that a non-empty archive was parsed and restored
objects exist. Application-level validation should also check expected
projects/queues/jobs/schedules, migration version, and representative API or
SDK queries before switching traffic.

## Redis, outbox, and scheduler recovery

PostgreSQL is authoritative; Redis is transport only. After restoring
PostgreSQL:

-   **Redis loss or rebuild:** Redis can be replaced with an empty instance.
    Workers call `EnsureGroup`, which idempotently creates the
    `relay-workers` consumer group and stream. Losing Redis does not lose
    accepted PostgreSQL job rows.
-   **Outbox resumption:** Durable `outbox_events` rows and jobs restored from
    the backup are published by the outbox publisher as usual. Unpublished
    dispatch events are not lost when Redis was unavailable.
-   **Pending-job redispatch:** The existing `reconcilePendingJobs` pass in
    the outbox publisher finds pending jobs whose dispatch is stale or missing
    and which have no unpublished dispatch event, then creates a new
    transactional outbox event. This recovers pending jobs whose Redis
    message was lost, including after a restore.
-   **Processing-job recovery:** workers run `RecoverStaleJobs` on their
    recovery interval. A restored processing job whose lease has expired is
    either rescheduled or marked dead according to its attempt limit. The
    backup may contain an in-flight attempt from before the restore; expect
    recovery and possible duplicate execution.
-   **Scheduler state:** schedules, occurrences, and `next_run_at` are
    restored from PostgreSQL. The scheduler claims due schedules safely with
    row locks and unique occurrence keys. It materializes at most the
    currently due occurrence for a schedule after an outage rather than
    replaying every missed interval into an unbounded backlog.
-   **Repeated external side effects:** point-in-time restore rewinds
    PostgreSQL, so jobs that completed successfully after the backup time can
    appear pending or completed at their older state and execute again. Use
    idempotency keys and idempotent/deduplicated external handlers. Relay
    does not provide exactly-once side effects.

## Disaster scenarios

| Scenario | Response |
| --- | --- |
| PostgreSQL unavailable | API, worker, and scheduler cannot persist or dispatch work. Keep or rebuild Redis independently. When PostgreSQL is available, restore the latest verified backup into a clean database if the original is unrecoverable, validate it, point `DATABASE_URL` at it, and restart Relay processes. |
| Data corruption or accidental deletion | Stop writes that could worsen damage. Verify the chosen backup. Create a new empty target database and restore there; do not restore over the existing database. Expect data loss after the backup timestamp and possible repeated side effects for jobs restored to active states. |
| Redis loss | No PostgreSQL restore is required for Redis loss alone. Start a replacement Redis; workers recreate the group, the outbox publisher republishes unpublished events, and reconciliation redispatches eligible pending jobs. Some duplicate execution is possible. |
| Failed restore | `--single-transaction` rolls back and the target remains empty. Fix the reported cause (permissions, missing database, disk, incompatible client, or missing extension), create/confirm an empty target, and retry. Do not point Relay at a partially restored database. |
| Backup corruption | Verification fails before restore and the target is untouched. Preserve the corrupt files for diagnosis, do not delete other generations, and restore the most recent verified backup that is stored off-host. |
| Recovery after an incomplete migration | Restore the last verified pre-failure backup into a new empty database. Check `goose status` and application compatibility before applying remaining migrations with `goose ... up`. If migrations were partially applied only in the damaged database, do not copy that schema state into the target. Exercise the upgrade on disposable infrastructure first. |
| Backup job failure | A failed dump exits non-zero and does not publish a new archive/manifest. Alert on exit status and missing fresh manifests; keep the previous verified backup. |

## Security checklist

-   Never commit passwords, `.env` files, dumps, or manifests containing real
    data.
-   Keep backup directories mode `0700` and files mode `0600`; store copies in
    access-controlled, encrypted-at-rest storage off the database host.
-   Avoid shell interpolation of untrusted paths or URLs. Treat the manifest
    and backup directory as trusted operator inputs.
-   Do not place credentials in process arguments, logs, manifests, or CI
    artifacts.
-   Validate restore target names and require an empty, explicitly supplied
    target. Never point a restore at the live source database.
-   Restrict who can read backups: they contain API-key hash metadata and job
    payloads even though plaintext API keys are not stored by Relay.

## Tested behavior

Automated tests in `internal/backup` exercise the following against disposable
PostgreSQL, and the Redis recovery test also requires disposable Redis:

-   applying all Relay migrations to an empty database and populating
    projects, API keys, queues, jobs across lifecycle states, attempts,
    schedules, occurrences, and published/unpublished outbox records;
-   creating and verifying a backup, checking manifest fields, permissions,
    archive header/listing, and confirming the source is unchanged;
-   restoring into a separate empty database and comparing table data,
    relationships, schema structure, sequences, project isolation, read-only
    application queries, and foreign-key/unique/check enforcement;
-   failure cases for existing backup collisions, invalid credentials,
    unavailable PostgreSQL, insecure backup directories, malformed/invalid
    manifests, missing/truncated/corrupted archives, bad checksums, invalid or
    non-empty restore targets, missing targets, and insufficient target
    privileges with atomic rollback; and
-   restoring a database with stranded pending jobs, recreating the Redis
    consumer group, publishing/reconciling through the outbox publisher, and
    executing the jobs through a worker to completed durable attempts.

These tests validate the backup-only workflow above. They do not test WAL
archiving, PITR, encrypted backup storage, off-site replication, or measured
production RTO.
