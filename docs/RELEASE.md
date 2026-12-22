# Release Engineering

> **Status: proposed, not yet implemented.** No release workflow, registry
> publication, Git tag, or version metadata exists yet. This document defines
> the reviewed design; implementing any item requires explicit approval.
> Procedures here are marked **(unverified)** until exercised end to end.

Relay releases are traceable to an exact Git commit and immutable container
digests. A release is never identified only by a moving tag such as `latest`
or `staging`.

## 1. Versioning strategy

Relay uses [Semantic Versioning](https://semver.org/) `MAJOR.MINOR.PATCH`.
While the API is pre-1.0, minor versions may include incompatible changes;
the API documentation records them.

-   **First controlled staging release: `0.1.0`.** A release candidate may be
    tagged first as `0.1.0-rc.1`; `0.1.0` is tagged only after staging
    acceptance.
-   Git tags are annotated, signed where a signing key is available, and named
    `v<version>` (for example `v0.1.0`, `v0.1.0-rc.1`). Tags are created only on
    commits already pushed to `main` and covered by a successful CI run.
-   Tags are never moved or recreated. A released version is immutable.
-   Container image tags mirror the version without the `v`
    (`0.1.0`, `0.1.0-rc.1`) and also include `sha-<12-character commit>`.
    Deployments reference image **digests**, never floating tags.
-   A moving `staging` tag may exist for convenience but must never be used in
    a deployment command.

## 2. Artifact identity and traceability

Each release records:

| Artifact | Identity |
| --- | --- |
| Source | Git tag `v<version>` → exact commit SHA |
| API image | `ghcr.io/theakinwande/relay-api@sha256:...` |
| Worker image | `ghcr.io/theakinwande/relay-worker@sha256:...` |
| Scheduler image | `ghcr.io/theakinwande/relay-scheduler@sha256:...` |
| Backup image | `ghcr.io/theakinwande/relay-backup@sha256:...` |
| SBOMs | Per-image SPDX or CycloneDX files, attached to the GitHub Release |
| Checksums | `checksums.txt` with SHA-256 sums of SBOM and metadata files |

The release notes contain the commit SHA and all four image digests. A
deployment is reproducible only if the operator verifies those digests.

## 3. Changelog and release notes

`CHANGELOG.md` uses the [Keep a Changelog](https://keepachangelog.com/) format:

``` markdown
## [Unreleased]

## [0.1.0-rc.1] - YYYY-MM-DD

### Added
### Changed
### Fixed
### Security
### Upgrade notes
### Known limitations
```

Every release note includes:

-   Version and date, commit SHA, and image digests.
-   Summary and user-visible changes.
-   Database migration and compatibility notes (forward-only; no automatic
    down migrations).
-   Security fixes and required configuration changes.
-   Verification commands and links to SBOM/checksum assets.
-   Known limitations and rollback guidance.

## 4. Version metadata in binaries

There is currently **no version flag, version endpoint, or embedded version
metadata**; `relay-backup` manifests record PostgreSQL and `pg_dump` versions
only. Proposed smallest implementation (requires approval before code changes):

``` go
// internal/version/version.go
package version

var (
    Version   = "dev"
    Commit    = "unknown"
    BuildDate = "unknown"
)
```

-   Each `cmd/*` binary exposes `--version`, printing these values.
-   Docker and Makefile builds inject them with
    `-X github.com/theakinwande/relay/internal/version.Version=...` (and
    `Commit`/`BuildDate`) via build arguments.
-   No HTTP version endpoint is added; the API contract is unchanged.

## 5. CI release workflow design (not implemented)

The existing `.github/workflows/ci.yml` already covers formatting, vet, build,
unit tests, PostgreSQL/Redis integration tests, race detection, migration
up/down, and `govulncheck`. A new `release.yml` should **not duplicate** those
jobs. Design:

``` text
tag v<version> pushed
        |
        v
preflight (contents: read)
  - tag matches SemVer and exists on a commit reachable from main
  - CI run for the exact SHA succeeded (gh api query)
  - working tree/artifact inputs identified
        |
        v
build-scan (matrix: api, worker, scheduler, backup)
  - docker buildx build --target <t> with VERSION/COMMIT/BUILD_DATE
  - generate SBOM, scan image (fail on fixed HIGH/CRITICAL)
  - push by digest to GHCR only if all scans pass
  - record digest per component
        |
        v
release (contents: write)
  - create GitHub Release for the existing tag
  - attach SBOMs, checksums.txt, digests.txt, release notes
        |
        v
staging deploy (separate workflow_dispatch, environment: staging)
  - requires manual approval; never automatic
```

Workflow rules:

-   Trigger only on `push: tags: ['v[0-9]+.[0-9]+.[0-9]+*']` or an explicit
    `workflow_dispatch` for a pre-existing, CI-verified tag.
-   Top-level `permissions: contents: read`; grant `packages: write` only to
    the build job and `contents: write` only to the release job. Add
    `id-token: write` only if keyless signing/provenance is adopted.
-   Pin every action to a full commit SHA, as the existing CI does.
-   Use `GITHUB_TOKEN` for GHCR where possible; no long-lived PAT in the
    workflow.
-   Use an `environment:` with required reviewers for publishing and for
    staging deployment.
-   Never echo secrets; do not build from `pull_request_target`.
-   `concurrency` must not cancel an in-progress release.

## 6. Container registry strategy

GitHub Container Registry (GHCR) fits the existing GitHub repository. It is
not yet configured and registry permissions are unverified.

| Item | Proposed value |
| --- | --- |
| Registry | `ghcr.io` |
| Owner | `theakinwande` |
| Images | `relay-api`, `relay-worker`, `relay-scheduler`, `relay-backup` |
| Release tags | `<version>` and `sha-<12>` |
| Deploy reference | `@sha256:<digest>` |
| Moving tag | `staging` (convenience only, never deployed) |
| Pull model | Private packages with a scoped read token on the staging host; public only if the repository is public |
| Push auth | GitHub Actions `GITHUB_TOKEN` with `packages: write` |
| Retention | Keep all release versions indefinitely; keep SHA-only tags 90 days unless deployed; delete untagged versions after 30 days |
| Provenance | BuildKit `provenance: mode=max`, SBOM attestation, optional keyless `cosign` signature |
| Scanning | Scan the locally built image before push; re-scan published digests weekly |

No image may be pushed until the registry, package visibility, and token scope
are confirmed and the publish step is approved.

## 7. Release blockers and approval gates

Before a staging release:

-   [ ] Approve version `0.1.0-rc.1` and the version-metadata implementation.
-   [ ] Push the local commits on `main` (approval required).
-   [ ] Create/approve the `release.yml` workflow and GHCR package settings.
-   [ ] Confirm GHCR authentication and package visibility.
-   [ ] Appoint the staging host/domain and secret delivery mechanism.
-   [ ] Provision staging (approval required; see `docs/STAGING.md`).
-   [ ] Add `CHANGELOG.md` and a license decision before distributing source.

## 8. Release checklist (unverified)

1.  CI green on the exact commit; no skipped required integration tests.
2.  `CHANGELOG.md` updated and version chosen.
3.  Tag `v<version>` created on the verified commit (after push approval).
4.  Release workflow builds, scans, signs/attests, and publishes by digest.
5.  GitHub Release contains notes, digests, SBOMs, and checksums.
6.  Staging deployment is approved and follows `docs/STAGING.md`.
7.  Staging acceptance recorded; `0.1.0` tagged only if accepted.
8.  No secrets or generated artifacts are committed.
