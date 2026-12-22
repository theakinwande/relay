# Release Engineering

> **Status: partially implemented.** Implemented locally and verified in this
> repository: embedded version metadata with `--version`, digest-pinned base
> images, `CHANGELOG.md`, release-notes template, `SECURITY.md`, and a
> non-publishing release verification workflow. Not implemented or not
> authorized: Git tags, registry publication, a publishing workflow, and any
> staging deployment. Nothing has been pushed, tagged, published, or deployed.

Relay releases are traceable to an exact Git commit and immutable container
digests. A release is never identified only by a moving tag such as `latest`
or `staging`.

## 1. Versioning strategy

Relay uses [Semantic Versioning](https://semver.org/) `MAJOR.MINOR.PATCH`.
While the API is pre-1.0, minor versions may include incompatible changes;
the API documentation records them.

-   **First controlled staging release: `0.1.0-rc.1`.** The final `0.1.0`
    tag is created only after staging acceptance.
-   Git tags are annotated, signed where a signing key is available, and named
    `v<version>` (for example `v0.1.0-rc.1`). Tags are created only on commits
    already pushed to `main` and covered by a successful CI run.
-   Tags are never moved or recreated. A released version is immutable.
-   Container image tags mirror the version without the `v` (`0.1.0-rc.1`)
    and also include `sha-<12-character commit>`. Deployments reference image
    **digests**, never floating tags.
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
| SBOMs | Per-image SPDX attestations from BuildKit, attached to release artifacts |
| Checksums | `checksums.txt` with SHA-256 sums of SBOM/OCI artifacts and scan reports |

The chain is: tag → commit SHA → build args (`VERSION`, `COMMIT`,
`BUILD_DATE`) → image manifest digest → SBOM/provenance attestation →
checksums. The release notes contain the commit SHA and all four image
digests.

## 3. Changelog and release notes

`CHANGELOG.md` uses the [Keep a Changelog](https://keepachangelog.com/) format
and currently contains an unreleased `0.1.0-rc.1` entry. Entries marked
`unreleased` have not been tagged or published.

Every release note follows `docs/RELEASE_NOTES_TEMPLATE.md` and includes:

-   Version, date, commit SHA, and image digests.
-   Summary and user-visible changes.
-   Database migration and compatibility notes (forward-only; no automatic
    down migrations).
-   Security fixes and required configuration changes.
-   Verification commands and links to SBOM/checksum assets.
-   Known limitations and rollback guidance.

## 4. Version metadata in binaries

Implemented in `internal/version`:

``` go
var (
    Version   = "dev"
    Commit    = "unknown"
    BuildDate = "unknown"
)
```

-   `relay-api`, `relay-worker`, `relay-scheduler`, and `relay-backup` accept
    `--version` (and `-version`) and print one consistent line:
    `<command> version <version> (commit <commit>, built <build-date>)`.
-   The flag is handled before configuration loading or any database/Redis
    connection, so version output works with dependencies unreachable.
-   Defaults are deterministic (`dev`/`unknown`/`unknown`); plain `go build`
    does not depend on Git or the local clock.
-   `Dockerfile` accepts `VERSION`, `COMMIT`, and `BUILD_DATE` build arguments
    and injects them with `-ldflags -X`. Example:
    ``` bash
    docker build --target api \
      --build-arg VERSION=0.1.0-rc.1 \
      --build-arg COMMIT="$(git rev-parse HEAD)" \
      --build-arg BUILD_DATE="$(git show -s --format=%cI HEAD)" \
      -t relay-api:0.1.0-rc.1 .
    ```
-   No public HTTP version endpoint exists; the API contract is unchanged.

## 5. Release verification workflow

`.github/workflows/release.yml` is implemented as a **verification-only**
workflow. It builds and scans all four targets but has no registry login,
push, tag creation, or GitHub Release step.

``` text
tag v<version> pushed (or workflow_dispatch with an existing tag)
        |
        v
preflight (contents: read, actions: read)
  - SemVer validation
  - tagged commit reachable from origin/main
  - successful CI run for the exact SHA
  - CHANGELOG entry and release-notes template present
        |
        v
build + scan matrix (contents: read)
  - Buildx build with VERSION/COMMIT/BUILD_DATE
  - OCI export with SPDX SBOM and provenance (mode=max)
  - second build --load for scanning
  - Trivy: fail on fixed HIGH/CRITICAL
  - image ID, checksums, scan report uploaded as workflow artifact
```

Details:

-   Trigger: `push` on `v*` tags or manual dispatch for a verified tag.
-   Actions are pinned to full commit SHAs.
-   Top-level `permissions: contents: read`; the preflight job adds
    `actions: read` only to query CI runs. No job has `packages: write` or
    `contents: write`.
-   Release build arguments contain only version, commit, and commit date.
-   Artifacts are retained 30 days for review; they are not a release.

A publishing workflow is intentionally absent and requires separate approval.
It must run in a protected `release` environment, push the exact tested
digests (never rebuild silently), request `packages: write` (plus
`contents: write` only for a GitHub Release), and attach SBOMs, checksums, and
digests.

## 6. Container registry strategy

GitHub Container Registry (GHCR) fits the existing GitHub repository. It is
not configured, and registry permissions are unverified.

| Item | Proposed value |
| --- | --- |
| Registry | `ghcr.io` |
| Owner | `theakinwande` |
| Images | `relay-api`, `relay-worker`, `relay-scheduler`, `relay-backup` |
| Release tags | `<version>` and `sha-<12>` |
| Deploy reference | `@sha256:<digest>` |
| Moving tag | `staging` (convenience only, never deployed) |
| Pull model | Private packages with a scoped read token on the staging host; public only if the repository is public |
| Push auth | GitHub Actions `GITHUB_TOKEN` with `packages: write` in a future publish job |
| Retention | Keep all release versions indefinitely; SHA-only tags 90 days unless deployed; untagged versions 30 days |
| Provenance | BuildKit `provenance: mode=max`, SBOM attestation, optional keyless `cosign` signature |
| Scanning | Pre-publish scan plus weekly re-scan of published digests |

No image may be pushed until the registry, package visibility, and token
scope are confirmed and the publish step is approved.

## 7. Base image and dependency security policy

### Go dependencies

-   Keep the dependency set small; a new module requires a concrete need and
    review of maintenance, license, and security posture.
-   Update deliberately with `go get <module>@<version>`, `go mod tidy`,
    `go test ./...`, `go test -race ./...`, and `govulncheck ./...`. CI runs
    `govulncheck` on every change.
-   Review upstream changelogs for security-relevant changes. Do not bulk
    upgrade unrelated modules in the same change.

### Docker base images

-   All base images are pinned by multi-architecture manifest digest in
    `Dockerfile` (`golang:1.26-alpine`, `alpine:3.21`,
    `postgres:16-alpine`).
-   To update: choose the intended tag, run
    `docker buildx imagetools inspect <image>:<tag>`, verify the digest and
    architecture coverage, rebuild and test all four targets, and replace only
    the digest in a focused change.
-   The backup image must keep PostgreSQL client tools at the supported server
    major version (currently 16) until the server is upgraded and tested.
-   Never guess a digest or update it without verifying the tag it represents.

### Vulnerability evaluation and exceptions

-   Images are scanned for `HIGH` and `CRITICAL` OS/library findings. The
    release workflow fails when such a finding has a fix available
    (`ignore-unfixed: true` reports unfixed findings without failing).
-   Unfixed or unavoidable findings are reviewed for exploitability in Relay's
    runtime context (non-root, no shell exposure, network position, whether the
    vulnerable code path is reachable) before an exception is considered.
-   Exceptions require a written justification, an owner, an expiry date, and
    a link to the upstream fix or tracking issue. Blanket suppression of a
    severity, scanner, or image is not allowed.
-   Re-scan published digests weekly and after any base image update.

### Digest verification

Verify a digest corresponds to the intended image with
`docker buildx imagetools inspect <image>:<tag>` or the local
`RepoDigests` from `docker image inspect`. A digest is only accepted when the
tag, architecture, and expected version agree.

## 8. Release blockers and approval gates

Before a staging release:

-   [x] Version metadata and `--version` implemented locally.
-   [x] `CHANGELOG.md`, release-notes template, and `SECURITY.md` added.
-   [x] Base images pinned by digest.
-   [x] Non-publishing release verification workflow.
-   [ ] Push the local commits on `main` (approval required).
-   [ ] Create and push tag `v0.1.0-rc.1` (approval required).
-   [ ] Approve and configure GHCR packages and authentication.
-   [ ] Implement/approve the publishing workflow.
-   [ ] Appoint the staging host/domain and secret delivery mechanism.
-   [ ] Provision staging (approval required; see `docs/STAGING.md`).
-   [ ] Decide on a license before distributing source.

## 9. Release checklist (unverified)

1.  CI green on the exact commit; no skipped required integration tests.
2.  `CHANGELOG.md` updated and version chosen.
3.  Tag `v<version>` created on the verified commit (after push approval).
4.  Release verification workflow builds and scans all four targets.
5.  Publishing job (separate approval) pushes the exact tested digests.
6.  GitHub Release contains notes, digests, SBOMs, and checksums.
7.  Staging deployment is approved and follows `docs/STAGING.md`.
8.  Staging acceptance recorded; final version tagged only if accepted.
9.  No secrets or generated artifacts are committed.
