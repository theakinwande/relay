# Relay Release Notes Template

Copy this template into the GitHub Release (or `CHANGELOG.md` entry) and fill
every placeholder. Delete sections that genuinely do not apply; do not leave
unverified claims.

``` markdown
# Relay <version>

- **Release date:** <YYYY-MM-DD>
- **Git tag / commit:** v<version> / <full commit SHA>
- **Pre-release:** <yes/no>

## Image digests

| Component | Image | Digest |
| --- | --- | --- |
| API | ghcr.io/theakinwande/relay-api | sha256:<digest> |
| Worker | ghcr.io/theakinwande/relay-worker | sha256:<digest> |
| Scheduler | ghcr.io/theakinwande/relay-scheduler | sha256:<digest> |
| Backup | ghcr.io/theakinwande/relay-backup | sha256:<digest> |

## Summary

<One paragraph describing the purpose of this release.>

## Changes

### Added
### Changed
### Fixed
### Security

## Upgrade and migration notes

- Migrations: <from version> -> <to version>
- Forward-only in deployment; no automatic down migration.
- Take and verify a backup before upgrading.
- Configuration changes required:
- Compatibility notes for running API/worker/scheduler versions during a
  rolling deployment:

## Verification

- CI run: <URL or run ID>
- Go tests / race / integration:
- Docker targets built:
- SBOMs and vulnerability scans:
- Staging acceptance: <not run / results and date>

## Known limitations

- Delivery is at-least-once; handlers must be idempotent.

## Rollback

<Redeploy previous image digests when no migration was applied. If a
migration was applied, follow the clean-target restore procedure in
docs/BACKUP_RECOVERY.md; never run destructive down migrations automatically.>
```
