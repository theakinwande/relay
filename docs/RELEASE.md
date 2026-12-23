# Release Engineering

> **Status: release candidate `0.1.0-rc.2`.** Implemented in this repository
> and verified locally: embedded version metadata with `--version`, digest-
> and package-pinned runtime images with reproducibility controls, independent
> OCI/attestation verification, a keyless Cosign signing workflow
> configuration, an independent signed-release consumer verifier, tests
> including negative cases, and release documentation. The previous candidate
> tag `v0.1.0-rc.1` remains immutable but was **not** release-ready: its
> exact-commit CI failed on PostgreSQL 18 client resolution and a
> same-millisecond Redis Stream retention cutoff defect, and its release
> workflow run failed preflight without generating signed artifacts.
> `v0.1.0-rc.2` contains both fixes and deterministic regression coverage.
> Real GitHub OIDC keyless signing evidence comes only from a GitHub Actions
> workflow run for an exact immutable tag and independent verification of its
> uploaded artifacts; no published registry image or GitHub Release exists.

Relay releases are traceable to an exact Git commit and immutable container
digests. A release is never identified only by a moving tag such as `latest`
or `staging`.

## 1. Versioning strategy

Relay uses [Semantic Versioning](https://semver.org/) `MAJOR.MINOR.PATCH`.
While the API is pre-1.0, minor versions may include incompatible changes;
the API documentation records them.

-   **Current release candidate: `0.1.0-rc.2`.** The earlier `v0.1.0-rc.1`
    tag remains immutable and is superseded because its exact-commit CI
    failed; it is not release-ready. The final `0.1.0` tag is created only
    after staging acceptance.
-   Git tags are annotated, signed where a signing key is available, and named
    `v<version>` (for example `v0.1.0-rc.2`). Tags are created only on commits
    already pushed to `main` and covered by a successful CI run.
-   Tags are never moved or recreated. A released version is immutable.
-   Container image tags mirror the version without the `v` (`0.1.0-rc.2`)
    and also include `sha-<12-character commit>`. Deployments reference image
    **digests**, never floating tags.
-   A moving `staging` tag may exist for convenience but must never be used in
    a deployment command.

## 2. Artifact identity and traceability

Each release records:

| Artifact | Identity |
| --- | --- |
| Source | Git tag `v<version>` → exact commit SHA |
| API image | `ghcr.io/theakinwande/relay-api@sha256:...` (future registry target; workflow currently exports local OCI archives) |
| Worker image | `ghcr.io/theakinwande/relay-worker@sha256:...` (same) |
| Scheduler image | `ghcr.io/theakinwande/relay-scheduler@sha256:...` (same) |
| Backup image | `ghcr.io/theakinwande/relay-backup@sha256:...` (same) |
| OCI artifact | `<target>.oci.tar` containing the image plus attestation manifests; Cosign-signed by `release.yml` when run for an immutable tag |
| SBOM | Raw SPDX JSON attestation statement (`<target>.sbom.spdx.json`); Cosign-signed by `release.yml` when run for an immutable tag |
| Provenance | Raw SLSA v1 provenance statement (`<target>.provenance.json`), post-processed to bind the image subject and BuildKit builder ID; Cosign-signed by `release.yml` when run for an immutable tag |
| Binding report | `<target>.binding.json` recording the post-processing (old/new statement digests and builder identity) |
| Signatures | `<target>.oci.tar.sigstore.json`, `<target>.sbom.spdx.json.sigstore.json`, `<target>.provenance.json.sigstore.json` and `<target>.signatures.json` |
| Checksums | `checksums.txt` with SHA-256 sums of the OCI tar, SBOM, provenance, binding, metadata, signing report, signature bundles, and scan report |

Only the OCI tar and the raw SBOM and provenance statements are Cosign-signed.
`metadata.json`, `binding.json`, `signatures.json`, `trivy-<target>.txt`, and
`checksums.txt` are auxiliary files: the first three are cross-checked against
the signed artifacts by the consumer verifier, while the scan report and
checksum manifest are informational integrity aids rather than authenticated
release inputs.

The chain is: tag → commit SHA → build args (`VERSION`, `COMMIT`,
`BUILD_DATE`, `SOURCE_DATE_EPOCH`) → image manifest digest → post-processed
SBOM/provenance attestation statements → Cosign keyless signatures bound to
the exact artifact bytes and workflow identity → checksums. The release notes
contain the commit SHA and all four image digests.

## 3. Changelog and release notes

`CHANGELOG.md` uses the [Keep a Changelog](https://keepachangelog.com/) format
and currently contains entries through `0.1.0-rc.2`. Entries marked
`unreleased` have not been tagged or published.

Every release note follows `docs/RELEASE_NOTES_TEMPLATE.md` and includes:

-   Version, date, commit SHA, and image digests.
-   Summary and user-visible changes.
-   Database migration and compatibility notes (forward-only; no automatic
    down migrations).
-   Security fixes and required configuration changes.
-   Verification commands, Cosign identity/issuer/Cosign version, and links to
    SBOM/checksum/signature assets.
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
      --build-arg VERSION=0.1.0-rc.2 \
      --build-arg COMMIT="$(git rev-parse HEAD)" \
      --build-arg BUILD_DATE="$(git show -s --format=%cI HEAD)" \
      --build-arg SOURCE_DATE_EPOCH="$(git show -s --format=%ct HEAD)" \
      -t relay-api:0.1.0-rc.2 .
    ```
-   No public HTTP version endpoint exists; the API contract is unchanged.

## 5. Reproducible builds and measured evidence

### Controls

Source, toolchain, and runtime inputs are fixed:

-   Base images and the Dockerfile frontend are pinned by multi-architecture
    manifest digest. No `apk upgrade` runs during a build.
-   The shared runtime base is the pinned `alpine:3.22` digest plus explicit
    pinned security package versions (`busybox=1.37.0-r24`,
    `busybox-binsh=1.37.0-r24`, `ssl_client=1.37.0-r24`,
    `libcrypto3=3.5.10-r0`, `libssl3=3.5.10-r0`); no floating runtime package
    resolution occurs. The pinned base fixes CA certificates and the rest of
    the runtime package set.
-   The backup target's PostgreSQL 16 client and every installed dependency in
    its closure are pinned to exact Alpine package versions
    (`postgresql16-client=16.16-r0`, `postgresql-common=1.2-r2`,
    `lz4-libs=1.10.0-r0`, `libpq=17.12-r0`,
    `ncurses-terminfo-base=6.5_p20250503-r0`,
    `libncursesw=6.5_p20250503-r0`, `readline=8.2.13-r1`,
    `zstd-libs=1.6.0-r1`, plus the five runtime security pins above). A
    withdrawn pin fails the build instead of silently changing the package
    set.
-   `/etc/shadow` last-change fields are normalized to `0` so the runtime
    layer does not depend on the build calendar date.
-   Go builds use `-trimpath`, `CGO_ENABLED=0`, the pinned Go 1.26.12 builder,
    and fixed `-ldflags`.
-   The workflow sets `SOURCE_DATE_EPOCH` from the tagged commit time and
    exports with `type=oci,...,rewrite-timestamp=true`; BuildKit rewrites
    image/archive timestamps and layer contents use that epoch.

### Two-build experiment (local host)

Measured on this host with Docker 29.10.2 and Buildx v0.39.0 from the
**uncommitted Stage E working tree** based on commit
`348b9964f1b1628c5d160100cee52141ab7b8c6c` (version `0.1.0-rc.1`, commit date
`2026-12-22T23:09:10+01:00`, `SOURCE_DATE_EPOCH=1797977350`) using the same
build arguments and
`--provenance=mode=max --sbom=true --output type=oci,rewrite-timestamp=true`.
The working-tree `Dockerfile` differs from that commit (pinned Alpine 3.22
base plus explicit security package pins), so these digests characterize the
reviewed working tree only. Re-run this experiment and the Trivy scans after
committing the changes, before citing digests as committed-release evidence.
These are pre-binding raw BuildKit exports; the workflow then applies the
attestation binder.

All four targets produced identical image facts across the two builds:

| Target | Image manifest digest (both builds) | Config digest (both builds) | Binary SHA-256 (both builds, extracted) | Raw SPDX SBOM digest (both builds) |
| --- | --- | --- | --- | --- |
| `api` | `sha256:f2b4aa27bc749b724fa6d0769c8a7ec6fb87dc1abb4b219f9e8bec3c91c89021` | `sha256:d101936243529393de6ac441bb246be9dd5301e17ea89d2cd1983ca44bb9d609` | `57082d08161ccec828691f57a554c01db52b6666a9c6e27ad8c93a539132a2b0` | `sha256:b58ec3ae31917c974bd5c0f3c9e56debfa22f879f1adba7620b96262eee19c37` |
| `worker` | `sha256:e61f3380154fc65d14d769ea9d31e86bf32ed6c9acb0cfcc95d54f813e83ef06` | `sha256:d43c29ba963f0592b3ae74eb332f74decbc296adcc2e85819901eff5522ee3dd` | `750956963581c24565b9dd2c972a1eb54e46ac0fd1b8baa926a0d8fedeeb386a` | `sha256:457d8e15698c0700d5dd04a01ccec758c3916ab4d2b508a0e63a2d8e07e15270` |
| `scheduler` | `sha256:52dc28ef30a61a6cde952ffc4b492adfd990aca1bf7e53deafe2f5e4e2017807` | `sha256:bd0a5d97799112f49b6e3807541a06ad0790244671d6978ca839ec849e33fc46` | `e7fa67f10b3e91dffd08f36368b486fdab0e48347cd17a4732892875c4d618d8` | `sha256:82b49565c09554573f33c006db277b56be27a3fcb22723c67c36d474ad8068e8` |
| `backup` | `sha256:c0c6a9c3d5a667ac22a0bd384bd3add192550a222195cb3e040ed5386e90732f` | `sha256:5327d332e8e60bc264f112a8ab88141d5120853bcc07411d6c3a1b81284a0835` | `008f48ef312c33901ff9f203f64f92718ae11d5ad41589cfdc08205c95b0cd0d` | `sha256:631b082474f51df7a3bfe809747e11bd9f3b1a1e4cd24166fabaa6c1f322885e` |

All five layer digests matched between the two builds for every target:
shared layers `710f3da1...` (base), `2094c12d...` (non-backup security update
layer), `64ae530b...` (backup package layer), `bf2fcb70...`, `8bd77152...`
(non-backup), `26b05a55...` (backup), and target application layers
`08380c12...` (`api`), `09335c5b...` (`worker`), `1af33577...`
(`scheduler`), and `d1844b39...` (`backup`). Extracted binary mtimes are
`1797977350` in both builds.

Trivy `v0.70.0` scanned the fresh bound OCI layouts for all four targets with
`HIGH,CRITICAL`, `ignore-unfixed`, and `exit-code 1`: **0 findings** (the
earlier unpinned base showed 13 fixable HIGH findings across busybox/openssl,
which the explicit security pins remove).

The SLSA v1 provenance statement and therefore the raw OCI archive were **not**
byte-identical between builds:

| Target | Provenance build 1 | Provenance build 2 | OCI tar build 1 | OCI tar build 2 |
| --- | --- | --- | --- | --- |
| `api` | `sha256:c84ce1d0629f13917a6a2467977e2597126beb1bc3c87fa54a116bca316d58ce` | `sha256:1aa6f3f40d272531b25c966079bebe376306ed82a85366a704c0e3f27aef0eca` | `e0f8b643e11b4861bc6bd6cb61efa8c3052334714af9d51b529c9abc3998ddf7` | `633bc6419a16f792bda7ce2962584696599ba3746229e89625c83455deeedbe1` |
| `worker` | `sha256:fc1033bbe6445add07de02e2bf7f02a85a4f9fdb847f5774b99757d6a92a991e` | `sha256:1c67e5bced33e5f084d1f7031251ab8eef14b4ed795abf2211df55a9f9547ba0` | `4a8c0c72db3e10498f7d4d02b57edc89b699213805bef322c28871b0f9982f09` | `9f2001f5596980439a2d60713cf730045b4cda7124ecf514b606544cb82d4b77` |
| `scheduler` | `sha256:de743788a883bcffae4280614f161df017ab59483918c88b5184e6086973bf23` | `sha256:fe58b9df97800e0edb9da2ffac2293e366597131e727f87aebb8b97391a917d7` | `43265bfad7e53ae4e999d83ea0f4763dee6df30cef3547fcea47a334b5ace901` | `05e35ad16824a97973299d4dabc1dd95591a1a310089059f3bf18f3b5c2cd061` |
| `backup` | `sha256:0c2db359906faaafab4b9d203b325605e34dfec693a99dd184ab48db6ccad674` | `sha256:4df9270c6dbd4556968d8914e2fe3be9dc3f0d40ea1e95e46bd6f3c78bfcee64` | `a4489d92f11a45d982d1f36752fe3c8cb7ccab3d55ac5a3de20f6bdb2c431a55` | `a8a483c6ed4d5e2d9170ea139d4bcdd94ed37bc6c49336944b357b3eb85c96b2` |

Observed provenance differences are BuildKit invocation metadata only:
`runDetails.metadata.invocationId`, `startedOn`, `finishedOn`,
`buildkit_metadata.source.infos[].digestMapping` (LLB step digests), and
`buildDefinition.internalParameters.buildConfig.digestMapping`. No source,
build argument, base image, layer, or SBOM content differed. Those metadata
fields change the attestation manifest digest (`api`:
`cbf42ecf...` → `876db29c...`), inner index digest, outer index digest and
therefore the tar hash. The workflow's binder changes only the attestation
subject and builder ID and preserves the remaining BuildKit provenance fields,
so these provenance-level differences remain in the signed release.

**Result:** image manifests, configs, all layers, binaries, and SPDX SBOM
statements are reproducible in this experiment; full byte-for-byte OCI
archive and SLSA provenance reproducibility is **not** claimed because
BuildKit embeds non-deterministic invocation metadata. Making provenance
byte-identical would require a documented normalization policy or upstream
BuildKit change, not silently stripping facts. Materially, the image digest
and SBOM/SBOM digest are stable, and signatures bind the exact produced
provenance and OCI archive.

### Updating pinned runtime inputs

Security updates are introduced deliberately, never via an implicit
`apk upgrade`:

1.  Choose the intended Alpine 3.22 / Go 1.26 patch / Dockerfile frontend /
    PostgreSQL 16 client package versions.
2.  Inspect tags with `docker buildx imagetools inspect <image>:<tag>` and
    verify digests, architecture coverage, and (for backup) the PostgreSQL
    client major version.
3.  Update the base digest, pinned package versions (including the explicit
    runtime security pins and backup closure), and Dockerfile comments in one
    focused change; rebuild all four targets and re-run the two-build
    comparison, test suite, Trivy scan, and release verification.
4.  Record new image/provenance digests in the release notes. Never guess a
    digest or pin a package version without verifying it resolves in the
    pinned repository.

## 6. Release workflow, keyless signing, and verification

`.github/workflows/release.yml` is implemented as a **non-publishing**
workflow: it builds, verifies, scans, and keyless-signs all four targets and
uploads a final signed artifact directory. It has no registry login, push, tag
creation, GitHub Release, `packages: write`, or `contents: write` step.

The workflow ran for `v0.1.0-rc.1` (run `51420669000`) and failed preflight
because exact-commit CI (run `51420631590`) failed for the PostgreSQL 18
client resolution and same-millisecond Redis Stream retention cutoff defects;
the build, verify, scan, and sign jobs were skipped and no signed artifacts
were generated. `v0.1.0-rc.2` fixes both defects (CI explicitly selects and
asserts `/usr/lib/postgresql/16/bin` clients, and retention uses the corrected
millisecond cutoff boundary with deterministic tests). Its workflow syntax
and shell scripts are validated locally with `actionlint`/`shellcheck`, and
the Python signer/verifier are tested locally with a stub Cosign executable;
real GitHub OIDC keyless signing evidence exists only after the workflow runs
for the immutable tag and its artifacts are independently verified.

### Workflow stages

``` text
tag v<version> pushed (or workflow_dispatch from that exact tag ref)
        |
        v
preflight (contents: read, actions: read)
  - event/ref/tag validation: requires GITHUB_REF_TYPE=tag, exact
    GITHUB_REF=refs/tags/<tag>, GITHUB_REF_NAME=<tag>
  - SemVer validation of vMAJOR.MINOR.PATCH[-pre][+build]
  - annotated tag (git cat-file -t = tag) matching the exact checked-out commit
  - tag is unambiguous at HEAD and resolves to GITHUB_SHA
  - tagged commit reachable from origin/main
  - successful CI run for the exact commit via GitHub API
  - non-empty, non-unreleased CHANGELOG section + release-notes template
        |
        v
build matrix (contents: read)
  - one Buildx build per target: --platform linux/amd64
  - build args VERSION, COMMIT, BUILD_DATE, SOURCE_DATE_EPOCH
  - --provenance=mode=max --sbom=true
  - --output type=oci,dest=...,rewrite-timestamp=true
  - extract OCI layout; bind attestations (subject + builder ID only)
  - regenerate release tar from the bound layout
  - upload build-<target>-<version>: OCI tar + binding report
        |
        v
verify matrix (contents: read)
  - safely extract uploaded OCI tar (path/type/duplicate checks)
  - scripts/verify_oci_release.py checks image identity, platform, config,
    layers, embedded --version output, raw SBOM/provenance bytes, subjects,
    build args, source repository, VCS revision, builder ID
  - emit metadata, standalone raw SBOM/provenance files
  - upload verified-<target>-<version>: OCI tar, binding, metadata, SBOM,
    provenance
        |
        v
scan matrix (permissions: {})
  - safely extract exactly the verified OCI layout
  - Trivy action pinned; Trivy v0.70.0 explicit; severity HIGH,CRITICAL;
    ignore-unfixed: true; exit-code: '1'; scans the exact verified layout
  - upload scan-<target>-<version> report even when scan fails
        |
        v
sign matrix (contents: read, id-token: write ONLY here)
  - install Cosign by pinned action with explicit cosign-release: v3.1.7
  - download verified files + Trivy report; safely extract OCI layout
  - scripts/sign_release_artifacts.py validates GitHub Actions env/ref/SHA,
    repository/workflow/tag/commit, re-verifies the OCI layout and raw bytes,
    signs OCI tar, raw SBOM, and raw provenance using Cosign keyless
    `sign-blob --oidc-provider github-actions --oidc-client-id sigstore
    --bundle ...`, immediately verifies each bundle with exact identity/issuer
  - writes <target>.signatures.json; cleans partial bundles on failure
  - assembles release-<target>-<version>/ with 10 release files + checksums.txt
  - uploads final signed release artifact
```

Security and contract details:

-   Triggers are `push` on `v*` tags and manual `workflow_dispatch` with a
    `tag` input. Dispatch is rejected unless the workflow run's own
    `GITHUB_REF` is exactly `refs/tags/<tag>`; a branch with the same name,
    another ref, non-annotated tags, or multiple tags at HEAD are rejected.
    Untrusted pull requests cannot trigger or sign.
-   All actions are pinned to full commit SHAs. Top-level permissions are
    `contents: read`; only `preflight` adds `actions: read` (to query CI runs)
    and only `sign` adds `id-token: write` (for OIDC).
-   `sigstore/cosign-installer` is pinned to commit
    `881c63bd87e38389154debd8331404ce7ca8a3ab`; because that action defaults to
    an older Cosign release, the workflow explicitly passes
    `cosign-release: v3.1.7`. The signer and consumer verifier additionally
    check `cosign version` reports `GitVersion: v3.1.7`.
-   Trivy is pinned explicitly to `v0.70.0`; fixed HIGH/CRITICAL OS/library
    findings fail the job. The scan report is uploaded even on failure.
-   There is exactly one build per target. Verification, scanning, and signing
    all use the exact OCI artifact produced by that build; nothing is rebuilt
    for scanning or signing. If the scan fails, the `sign` job does not run.
-   No long-lived signing key, `cosign.key`, `COSIGN_PASSWORD`, or personal
    token is used or accepted. `scripts/sign_release_artifacts.py` refuses to
    run unless `GITHUB_ACTIONS=true`, the GitHub ref/repository/workflow/SHA
    environment matches the requested tag/commit, and the ambient
    `ACTIONS_ID_TOKEN_REQUEST_URL`/`ACTIONS_ID_TOKEN_REQUEST_TOKEN` variables
    are present. It never prints the request token.
-   Signing is artifact-based, not registry-based: the exact local OCI tar,
    raw SBOM statement file, and raw provenance statement file are signed to
    `.sigstore.json` bundles. No registry publication is needed or performed.

### Signing identity and what is signed

Certificate identity for tag `v<version>` in
`<owner>/<repo>` (Relay: `theakinwande/relay`):

``` text
https://github.com/theakinwande/relay/.github/workflows/release.yml@refs/tags/v<version>
```

OIDC issuer: `https://token.actions.githubusercontent.com`.

Cosign requests the ambient GitHub Actions OIDC token with client ID
`sigstore`; Fulcio's GitHub identity places the `job_workflow_ref` in the
certificate SAN URI, so verification requires the exact workflow/tag identity
above. No regex or permissive identity matching is used.

Three exact byte sequences are signed per target and verified immediately:

1.  `<target>.oci.tar` (the verified bound OCI layout archive) →
    `<target>.oci.tar.sigstore.json`
2.  `<target>.sbom.spdx.json` (raw SPDX statement bytes from the OCI layout) →
    `<target>.sbom.spdx.json.sigstore.json`
3.  `<target>.provenance.json` (raw provenance statement bytes from the OCI
    layout) → `<target>.provenance.json.sigstore.json`

`<target>.signatures.json` records schema `relay-signing-report-v1`, target,
version, commit, tag, repository, canonical source repository, image manifest
digest, signing mode, exact certificate identity, OIDC issuer, Cosign version,
RFC3339 signing time, and for each artifact its path, SHA-256, bundle name,
bundle SHA-256, and bundle size.

### What the artifacts and signatures mean (and do not mean)

-   **Raw BuildKit statements:** BuildKit emits an SPDX SBOM and SLSA v1
    provenance attestation for the exact build. On this BuildKit version both
    statements have empty in-toto `subject` arrays and provenance has an empty
    `builder.id`.
-   **Post-processed statements (binding):**
    `scripts/bind_oci_attestations.py` fills only the in-toto subject with the
    image manifest digest and the provenance builder ID with
    `https://github.com/moby/buildkit`, canonicalizes the modified JSON, and
    updates the OCI descriptors; every other BuildKit fact is preserved and
    validated. The binding report records old/new statement digests. These
    post-processed statements are **not** unmodified BuildKit output and are
    unsigned until Cosign signs their exact bytes.
-   **Cosign signatures:** keyless Sigstore bundles over the exact OCI tar and
    raw statement bytes, with a Fulcio certificate identity bound to the
    GitHub Actions workflow/tag ref and issuer, and a transparency-log entry.
    Verification requires the pinned Cosign binary, exact identity, and exact
    issuer.
-   **OCI annotations:** `vnd.docker.reference.type=attestation-manifest` and
    `vnd.docker.reference.digest=<image manifest>` on the attestation manifest
    descriptor are OCI linkage metadata only, not cryptography. The verifier
    checks that annotation matches the image manifest digest; a mismatch
    fails.
-   **Provenance scope:** provenance is BuildKit SLSA v1 build provenance with
    the post-processed subject/builder identity. Relay does **not** claim full
    SLSA compliance or a certified build platform.

### Independent consumer verification

`scripts/verify_signed_release.py` verifies one downloaded
`release-<target>-<version>` directory without trusting the producer's
verification job:

1.  Requires exactly the 10 generated workflow files plus `checksums.txt`
    (11 entries total), rejects
    missing/extra/duplicate files and symlinks/non-regular entries, and
    verifies every SHA-256 checksum.
2.  Requires the pinned Cosign version (`v3.1.7` by default; override
    `--cosign-version` only deliberately).
3.  Safely extracts `<target>.oci.tar` to a temporary directory with path
    traversal, symlink, duplicate, entry-count, and size checks, then re-runs
    `scripts/verify_oci_release.py` against the expected target, version,
    commit, build date, platform, and canonical source repository.
4.  Recomputes metadata, raw SBOM bytes, and raw provenance bytes from the OCI
    layout and requires exact equality with the standalone
    `<target>.metadata.json`, `<target>.sbom.spdx.json`, and
    `<target>.provenance.json`.
5.  Validates `<target>.binding.json`: image name, image manifest digest,
    builder ID equal to verified provenance `builder.id`, and attestation
    statement digests equal to verified metadata attestations.
6.  Validates `<target>.signatures.json`: schema, target/version/commit/tag,
    repository, canonical source repository, image manifest digest, signing
    mode, exact expected certificate identity for
    `https://github.com/<repo>/.github/workflows/<workflow>@refs/tags/<tag>`,
    OIDC issuer, Cosign version, RFC3339 time, all three artifact kinds only,
    artifact paths, artifact SHA-256s, bundle names, bundle SHA-256s, and
    bundle sizes.
7.  Validates each bundle JSON structure (Sigstore bundle media type,
    `messageSignature`, `verificationMaterial`) and runs
    `cosign verify-blob --bundle ... --certificate-identity <exact identity>
    --certificate-oidc-issuer https://token.actions.githubusercontent.com`
    on all three artifacts. Any mismatch or non-zero exit fails closed.

Local tests (`scripts/test_release_signing.py`) cover signer refusal outside
GitHub Actions, environment/repository/workflow/tag/commit mismatches,
non-GitHub issuer, wrong Cosign version, exact `sign-blob`/`verify-blob`
arguments (keyless `github-actions`, client ID `sigstore`, no `--key` or
`--identity-token`), cleanup of partial bundles on sign/verify failure, and
consumer rejection of modified metadata/digest, modified OCI blob, modified
checksums, wrong certificate identity/issuer/repository/workflow/commit, wrong
provenance build args/VCS source, modified SBOM, modified provenance, missing
signature bundle, missing provenance attestation, mismatched attestation
subject, binding builder mismatch, wrong Cosign version, Cosign verification
failure, unexpected files, and wrong signature-report digests. All tests use
a stub Cosign executable and synthetic OCI fixtures; they do **not** create
real GitHub OIDC signatures.

Only the OCI tar, raw SBOM, and raw provenance bytes are Cosign-signed.
`metadata.json`, `binding.json`, and `signatures.json` are cross-checked
against those signed artifacts; `trivy-<target>.txt` and `checksums.txt` are
not authenticated by Cosign, so consumers should validate checksums over
locally trusted copies and treat the scan report as informational. The
verifier derives the expected certificate identity from `--repository` and
`--workflow` (defaults: `theakinwande/relay` and `release.yml`); Relay
consumers must keep `--repository theakinwande/relay` and must not override
them to accept signatures from another repository, workflow, branch, or tag.
The verifier is similarly strict about the expected issuer (`--issuer` defaults
to `https://token.actions.githubusercontent.com` and rejects anything else).

Consumer usage from a Relay checkout with a downloaded/exported release
directory (production verification needs the pinned Cosign v3.1.7 binary and
network access to Sigstore trust-root/transparency services unless a trusted
root is supplied):

``` bash
python3 scripts/verify_signed_release.py \
  --release-dir release-api-0.1.0-rc.2 \
  --target api \
  --version 0.1.0-rc.2 \
  --commit <full-40-hex-commit> \
  --build-date <commit-date-RFC3339> \
  --repository theakinwande/relay \
  --tag v0.1.0-rc.2 \
  --platform linux/amd64 \
  --cosign /path/to/cosign-v3.1.7
```

Direct Cosign verification of one signed artifact with the same exact
identity/issuer:

``` bash
cosign verify-blob \
  --bundle api.oci.tar.sigstore.json \
  --certificate-identity "https://github.com/theakinwande/relay/.github/workflows/release.yml@refs/tags/v0.1.0-rc.2" \
  --certificate-oidc-issuer "https://token.actions.githubusercontent.com" \
  api.oci.tar
```

### Local validation versus pending GitHub-hosted execution

Locally verified in this change:

-   CI installs `postgresql-client-16`, prepends
    `/usr/lib/postgresql/16/bin` via `GITHUB_PATH`, and asserts that `pg_dump`
    and `pg_restore` resolve there and report PostgreSQL major version 16 in
    both integration and race jobs.
-   Retention converts `MinAge` to the exclusive endpoint
    `(cutoff_ms + 1)-0`; deterministic Redis tests cover same-millisecond
    entries with `MinAge=0`, exact minimum-age cutoff preservation, and a
    cutoff older than the stream clock.
-   Python unit/integration-style tests for the OCI verifier, binder, signer,
    and signed-release consumer verifier (run with
    `PYTHONDONTWRITEBYTECODE=1 python3 -W error::ResourceWarning -m unittest discover -s scripts -p 'test_*.py'`).
-   Cosign v3.1.7 binary downloaded and SHA-256 verified; `cosign version`
    reports `v3.1.7`. A local key-based `sign-blob`/`verify-blob` smoke test
    confirmed the binary works and rejects tampering; that only exercises the
    tool, not GitHub OIDC keyless signing.
-   Workflow YAML parsed and statically linted with `actionlint v1.7.12` and
    `shellcheck v0.12.0` (no findings).
-   Two-build reproducibility experiment on all four targets (Section 5).

Not yet verified / pending approval for `v0.1.0-rc.2`:

-   Actual execution of `.github/workflows/release.yml` for the `v0.1.0-rc.2`
    annotated tag on GitHub Actions, including exact-commit CI success,
    OIDC token exchange, Fulcio certificate issuance, Rekor transparency-log
    inclusion, and independent verification of the uploaded signed artifacts.
-   A real GitHub-hosted signed release artifact for `v0.1.0-rc.2` verified
    with Cosign against the public Sigstore trust root.
-   Registry publication and GitHub Release creation (intentionally absent).

The failed `v0.1.0-rc.1` workflow run produced no artifacts and is not release
evidence. Synthetic test fixtures and stub signatures are not evidence of a
real keyless signing run.

### Final artifact layout

Per target, `release-<target>-<version>` contains:

``` text
<target>.oci.tar
<target>.oci.tar.sigstore.json
<target>.sbom.spdx.json
<target>.sbom.spdx.json.sigstore.json
<target>.provenance.json
<target>.provenance.json.sigstore.json
<target>.metadata.json
<target>.binding.json
<target>.signatures.json
trivy-<target>.txt
checksums.txt
```

`checksums.txt` covers every file except itself and is verified with
`sha256sum -c` before upload. These are locally verified workflow artifacts,
not published release artifacts; no registry image or GitHub Release exists.

### Publishing workflow (not implemented)

A publishing workflow is intentionally absent and requires separate approval.
When approved, it must run in a protected `release` environment from the
verified tag, push the exact tested digests (never rebuild silently), request
`packages: write` (plus `contents: write` only for a GitHub Release), and
attach SBOMs, provenance, Cosign signature bundles, checksums, and digests.
Registry-side keyless signing, if later required, must be separately reviewed
and must not replace artifact-bundle verification.

## 7. Container registry strategy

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
| Provenance | BuildKit `provenance: mode=max`, raw SBOM attestation, post-processed subject/builder binding, keyless `cosign` artifact bundles over OCI/SBOM/provenance bytes |
| Scanning | Pre-publish scan plus weekly re-scan of published digests |

No image may be pushed until the registry, package visibility, and token
scope are confirmed and the publish step is approved.

## 8. Base image and dependency security policy

### Go dependencies

-   The supported toolchain is Go 1.26.12; `scripts/check-go-version.sh`
    (wired into `make` targets and CI) fails with the required and detected
    versions when an older patch is active. `go.mod` keeps the language
    minimum (`go 1.26.0`) without a `toolchain` directive, so builds never
    download a toolchain implicitly.
-   Keep the dependency set small; a new module requires a concrete need and
    review of maintenance, license, and security posture.
-   Update deliberately with `go get <module>@<version>`, `go mod tidy`,
    `go test ./...`, `go test -race ./...`, and `govulncheck ./...`. CI runs
    `govulncheck` on every change.
-   Review upstream changelogs for security-relevant changes. Do not bulk
    upgrade unrelated modules in the same change.

### Docker base images and runtime packages

-   Base images and the Dockerfile frontend are pinned by digest in
    `Dockerfile` (`golang:1.26-alpine`, `alpine:3.22`). The backup target is
    built from the pinned Alpine runtime plus the exact pinned
    `postgresql16-client` package closure (no PostgreSQL server or `gosu`).
    Runtime stages do **not** run `apk upgrade`; the runtime package set is
    fixed by the base digest plus explicit pinned security package versions
    (`busybox`, `busybox-binsh`, `ssl_client` `1.37.0-r24`; `libcrypto3`,
    `libssl3` `3.5.10-r0`), and backup packages are pinned to exact versions
    so security updates are deliberate and builds are reproducible. If a pin
    disappears from the pinned repository, the build fails; update the pins
    and base digest together.
-   To update: choose the intended tag/package versions, run
    `docker buildx imagetools inspect <image>:<tag>`, verify the digest and
    architecture coverage, rebuild and test all four targets, re-run the
    two-build comparison and scans, and replace only the digest/package pins
    in a focused change.
-   The backup image must keep PostgreSQL client tools at the supported server
    major version (currently 16) until the server is upgraded and tested.
-   Never guess a digest or update it without verifying the tag it represents.

### Vulnerability evaluation and exceptions

-   Images are scanned for `HIGH` and `CRITICAL` OS/library findings with
    Trivy `v0.70.0` (explicitly pinned in the workflow). The release workflow
    fails when such a finding has a fix available
    (`ignore-unfixed: true` reports unfixed findings without failing). The
    scan report is uploaded even when the scan fails. Local scans of all four
    fresh bound OCI artifacts after the explicit security package pins
    reported zero HIGH/CRITICAL findings.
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
tag, architecture, and expected version agree. For release artifacts, use
`scripts/verify_signed_release.py` as described in Section 6 before deploying.

## 9. Release blockers and approval gates

Before a staging release:

-   [x] Version metadata and `--version` implemented locally.
-   [x] `CHANGELOG.md`, release-notes template, and `SECURITY.md` added.
-   [x] Base images pinned by digest; runtime package closure pinned; no
    implicit `apk upgrade`.
-   [x] Non-publishing release verification, scanning, and keyless signing
    workflow configured and statically validated (GitHub-hosted execution
    pending).
-   [x] Independent signed-release consumer verifier and negative tests
    implemented locally (real GitHub OIDC verification pending).
-   [x] Apache License 2.0 selected by the owner and added with the copyright
    notice in `NOTICE` (third-party dependencies retain their own licenses).
-   [ ] Push the local commits on `main` after owner approval.
-   [ ] Create and push annotated tag `v0.1.0-rc.2` (approval required; the
    immutable `v0.1.0-rc.1` tag is superseded and must not be moved).
-   [ ] Execute `.github/workflows/release.yml` on GitHub for the annotated
    tag and independently verify the real keyless signatures and uploaded
    artifacts.
-   [ ] Approve and configure GHCR packages and authentication.
-   [ ] Implement/approve the publishing workflow.
-   [ ] Appoint the staging host/domain and secret delivery mechanism.
-   [ ] Provision staging (approval required; see `docs/STAGING.md`).

## 10. Release checklist (unverified)

1.  CI green on the exact commit; no skipped required integration tests.
2.  `CHANGELOG.md` updated and version chosen.
3.  Annotated tag `v<version>` created on the verified commit (after push
    approval) and pushed.
4.  Release workflow builds, independently verifies, scans, keyless-signs all
    four targets, and uploads `release-<target>-<version>` artifacts.
5.  An independent consumer verifies each `release-<target>-<version>` with
    `scripts/verify_signed_release.py` and the pinned Cosign v3.1.7 binary
    (checksums, OCI/attestation binding, exact certificate identity/issuer,
    all three signature bundles).
6.  Publishing job (separate approval) pushes the exact tested digests.
7.  GitHub Release contains notes, digests, SBOMs, provenance, signatures, and
    checksums.
8.  Staging deployment is approved and follows `docs/STAGING.md`; staging
    acceptance is recorded; final version tagged only if accepted.
9.  No secrets or generated artifacts are committed.
