#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Independently verify a signed Relay release artifact directory.

A consumer downloads one ``release-<target>-<version>`` workflow artifact and
runs this script with the expected release metadata. The script:

- verifies the artifact checksum manifest and rejects missing/extra files;
- safely extracts the OCI tar and re-verifies the image identity, embedded
  --version output, Linux platform, raw SBOM/provenance bytes, subjects, build
  arguments, source repository, and commit from the OCI layout itself;
- compares the verified layout outputs with the standalone metadata, SBOM, and
  provenance files and with the binding report;
- validates the keyless signing report against the expected repository,
  workflow, tag ref, certificate identity, OIDC issuer, commit, and Cosign pin;
- verifies all three Cosign bundles over the exact artifact bytes using the
  pinned Cosign binary, exact certificate identity, and OIDC issuer.

No key-based or permissive identity verification is accepted. Synthetic test
fixtures can inject a stub Cosign executable; production verification requires
the pinned release binary and network access to Sigstore transparency-log and
trust-root services.
"""

import argparse
import contextlib
import datetime
import hashlib
import importlib.util
import io
import json
import os
import re
import stat
import subprocess
import sys
import tarfile
import tempfile

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
DEFAULT_ISSUER = "https://token.actions.githubusercontent.com"
DEFAULT_REPOSITORY = "theakinwande/relay"
DEFAULT_WORKFLOW = "release.yml"
DEFAULT_COSIGN_VERSION = "v3.1.7"
REPORT_SCHEMA = "relay-signing-report-v1"
TARGETS = ("api", "worker", "scheduler", "backup")
IMAGE_NAMES = {
    "api": "relay-api",
    "worker": "relay-worker",
    "scheduler": "relay-scheduler",
    "backup": "relay-backup",
}
REPOSITORY_RE = re.compile(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$")
WORKFLOW_RE = re.compile(r"^[A-Za-z0-9_.-]+\.ya?ml$")
VERSION_RE = re.compile(
    r"^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)"
    r"(-[0-9A-Za-z.-]+)?(\+[0-9A-Za-z.-]+)?$"
)
COMMIT_RE = re.compile(r"^[0-9a-f]{40}$")
DIGEST_RE = re.compile(r"^sha256:[a-f0-9]{64}$")
CHECKSUM_LINE_RE = re.compile(r"^(?P<hex>[a-f0-9]{64}) [ *](?P<name>.+)$")
MAX_TAR_MEMBERS = 100000
MAX_TAR_FILE_BYTES = 512 * 1024 * 1024
MAX_TAR_TOTAL_BYTES = 2 * 1024 * 1024 * 1024
COSIGN_TIMEOUT_SECONDS = 300

ARTIFACT_FILES = {
    "oci": ("{target}.oci.tar", "{target}.oci.tar.sigstore.json"),
    "sbom": (
        "{target}.sbom.spdx.json",
        "{target}.sbom.spdx.json.sigstore.json",
    ),
    "provenance": (
        "{target}.provenance.json",
        "{target}.provenance.json.sigstore.json",
    ),
}


class SignedReleaseVerificationError(Exception):
    """Expected verification failure for an invalid or mismatched release."""


def fail(message):
    raise SignedReleaseVerificationError(message)


def require_regular_file(path, label):
    try:
        info = os.lstat(path)
    except OSError as err:
        fail(f"{label} is missing or unreadable ({path}): {err}")
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode):
        fail(f"{label} must be a regular file, not a symlink or special file: {path}")


def sha256_file(path):
    digest = hashlib.sha256()
    try:
        with open(path, "rb") as handle:
            for chunk in iter(lambda: handle.read(1024 * 1024), b""):
                digest.update(chunk)
    except OSError as err:
        fail(f"read {path}: {err}")
    return digest.hexdigest()


def load_oci_verifier():
    path = os.path.join(SCRIPT_DIR, "verify_oci_release.py")
    spec = importlib.util.spec_from_file_location("verify_oci_release", path)
    if spec is None or spec.loader is None:
        fail(f"cannot load OCI release verifier from {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def run_cosign(command, timeout=COSIGN_TIMEOUT_SECONDS):
    try:
        return subprocess.run(
            command,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
    except FileNotFoundError:
        fail(f"cosign executable not found: {command[0]}")
    except subprocess.TimeoutExpired:
        fail(f"cosign timed out after {timeout}s: {' '.join(command[:3])}")
    except OSError as err:
        fail(f"run cosign: {err}")


def check_cosign_version(cosign, expected):
    proc = run_cosign([cosign, "version"])
    if proc.returncode != 0:
        fail(f"cosign version failed: {proc.stderr.strip()[:500]}")
    match = re.search(r"GitVersion:\s*(\S+)", proc.stdout)
    detected = match.group(1) if match else "unknown"
    if detected != expected:
        fail(f"cosign version is {detected}, expected pinned {expected}")
    return detected


def normalized_args(args):
    if not REPOSITORY_RE.match(args.repository):
        fail(f"invalid GitHub repository {args.repository!r}; expected owner/name")
    if not WORKFLOW_RE.match(args.workflow):
        fail(f"invalid workflow name {args.workflow!r}")
    if not VERSION_RE.match(args.version):
        fail(f"invalid release version {args.version!r}")
    tag = args.tag or f"v{args.version}"
    if tag != f"v{args.version}":
        fail(f"tag {tag!r} must equal 'v' + version ({'v' + args.version!r})")
    if not COMMIT_RE.match(args.commit):
        fail(f"commit must be a full lowercase 40-hex SHA: {args.commit!r}")
    if args.issuer != DEFAULT_ISSUER:
        fail(
            f"Relay release verification requires OIDC issuer "
            f"{DEFAULT_ISSUER!r}, got {args.issuer!r}"
        )
    ref = f"refs/tags/{tag}"
    identity = (
        f"https://github.com/{args.repository}/.github/workflows/"
        f"{args.workflow}@{ref}"
    )
    source_repository = f"https://github.com/{args.repository}"
    return tag, identity, source_repository


def expected_release_files(target):
    names = [
        f"{target}.metadata.json",
        f"{target}.binding.json",
        f"{target}.signatures.json",
        f"trivy-{target}.txt",
    ]
    for artifact_name, bundle_name in ARTIFACT_FILES.values():
        names.append(artifact_name.format(target=target))
        names.append(bundle_name.format(target=target))
    return sorted(names)


def verify_checksums(release_dir, expected_files):
    if os.path.islink(release_dir) or not os.path.isdir(release_dir):
        fail(f"release directory is missing or a symlink: {release_dir}")
    expected = set(expected_files)
    checksums_path = os.path.join(release_dir, "checksums.txt")
    require_regular_file(checksums_path, "checksum manifest")
    try:
        with open(checksums_path, "r", encoding="utf-8") as handle:
            lines = handle.read().splitlines()
    except (OSError, UnicodeDecodeError) as err:
        fail(f"read checksum manifest: {err}")
    if not lines:
        fail("checksum manifest is empty")

    listed = {}
    for line in lines:
        if not line.strip():
            fail("checksum manifest contains a blank line")
        match = CHECKSUM_LINE_RE.match(line)
        if not match:
            fail(f"malformed checksum manifest line: {line!r}")
        name = match.group("name")
        if "/" in name or "\\" in name or name in (".", ".."):
            fail(f"checksum manifest entry is not a release basename: {name!r}")
        if name == "checksums.txt":
            fail("checksum manifest must not list itself")
        if name in listed:
            fail(f"duplicate checksum manifest entry: {name!r}")
        if name not in expected:
            fail(f"checksum manifest lists unexpected file: {name!r}")
        listed[name] = match.group("hex")

    missing = sorted(expected - set(listed))
    if missing:
        fail(f"checksum manifest is missing required files: {missing}")
    if listed and set(listed) != expected:
        fail("checksum manifest does not cover the expected release files")

    try:
        entries = sorted(os.listdir(release_dir))
    except OSError as err:
        fail(f"list release directory: {err}")
    allowed_entries = expected | {"checksums.txt"}
    for entry in entries:
        full = os.path.join(release_dir, entry)
        if os.path.islink(full) or not os.path.isfile(full):
            fail(f"release directory contains a non-regular entry: {entry!r}")
        if entry not in allowed_entries:
            fail(f"release directory contains unexpected file: {entry!r}")

    for name in sorted(expected):
        full = os.path.join(release_dir, name)
        require_regular_file(full, f"release file {name}")
        actual = sha256_file(full)
        if actual != listed[name]:
            fail(
                f"release file {name} SHA-256 is {actual}, "
                f"checksum manifest expects {listed[name]}"
            )


def safe_extract_oci_tar(tar_path, dest):
    os.makedirs(dest, mode=0o700, exist_ok=True)
    seen = set()
    total = 0
    members = 0
    dest_real = os.path.realpath(dest)
    try:
        with tarfile.open(tar_path, "r:*") as archive:
            for member in archive:
                members += 1
                if members > MAX_TAR_MEMBERS:
                    fail(f"OCI tar exceeds the {MAX_TAR_MEMBERS}-member limit")
                name = member.name
                if name.startswith("./"):
                    name = name[2:]
                while name.endswith("/") and len(name) > 1:
                    name = name[:-1]
                if name in ("", "."):
                    continue
                if name.startswith("/") or ".." in name.split("/"):
                    fail(f"OCI tar contains an unsafe path: {member.name!r}")
                if "\\" in name:
                    fail(f"OCI tar contains a backslash path: {member.name!r}")
                if name in seen:
                    fail(f"OCI tar contains a duplicate entry: {name!r}")
                seen.add(name)
                target = os.path.realpath(os.path.join(dest_real, name))
                if os.path.commonpath([dest_real, target]) != dest_real:
                    fail(f"OCI tar entry escapes destination: {name!r}")
                if member.isdir():
                    os.makedirs(target, mode=0o700, exist_ok=True)
                    continue
                if not member.isfile():
                    fail(f"OCI tar contains a non-regular entry: {member.name!r}")
                if member.size > MAX_TAR_FILE_BYTES:
                    fail(f"OCI tar entry {name!r} exceeds the file size limit")
                total += member.size
                if total > MAX_TAR_TOTAL_BYTES:
                    fail("OCI tar exceeds the total size limit")
                parent = os.path.dirname(target)
                os.makedirs(parent, mode=0o700, exist_ok=True)
                source = archive.extractfile(member)
                if source is None:
                    fail(f"cannot read OCI tar entry {name!r}")
                with open(target, "wb") as handle:
                    for chunk in iter(lambda: source.read(1024 * 1024), b""):
                        handle.write(chunk)
    except SignedReleaseVerificationError:
        raise
    except (OSError, tarfile.TarError) as err:
        fail(f"extract OCI tar {tar_path}: {err}")
    if not os.path.isfile(os.path.join(dest, "index.json")):
        fail("OCI tar does not contain index.json")


def parse_json_file(path, label):
    require_regular_file(path, label)
    try:
        with open(path, "r", encoding="utf-8") as handle:
            data = json.load(handle)
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as err:
        fail(f"read {label} {path}: {err}")
    if not isinstance(data, dict):
        fail(f"{label} is not a JSON object")
    return data


def validate_bundle_structure(path, label):
    require_regular_file(path, label)
    try:
        with open(path, "r", encoding="utf-8") as handle:
            bundle = json.load(handle)
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as err:
        fail(f"read {label}: {err}")
    if not isinstance(bundle, dict):
        fail(f"{label} is not a JSON object")
    media_type = bundle.get("mediaType", "")
    if not isinstance(media_type, str) or not media_type.startswith(
        "application/vnd.dev.sigstore.bundle"
    ):
        fail(f"{label} has unexpected media type {media_type!r}")
    if not isinstance(bundle.get("messageSignature"), dict):
        fail(f"{label} is missing messageSignature")
    if not isinstance(bundle.get("verificationMaterial"), dict):
        fail(f"{label} is missing verificationMaterial")


def binding_statement_digests(binding):
    records = binding.get("attestations")
    if not isinstance(records, list) or not records:
        fail("binding report has no attestations list")
    digests = []
    for record in records:
        if not isinstance(record, dict):
            fail("binding report attestation entry is not an object")
        if record.get("image_manifest_digest") != binding.get("image_manifest_digest"):
            fail("binding report attestation entry references another image digest")
        statements = record.get("statements")
        if not isinstance(statements, list) or not statements:
            fail("binding report attestation entry has no statements list")
        for statement in statements:
            if not isinstance(statement, dict):
                fail("binding report statement entry is not an object")
            digest = statement.get("new_statement_digest")
            if not isinstance(digest, str):
                fail("binding report statement digest is missing")
            digests.append(digest)
    return digests


def validate_binding(binding, metadata, provenance_bytes, target, version):
    expected_image_name = f"{IMAGE_NAMES[target]}:{version}"
    if binding.get("image_name") != expected_image_name:
        fail(
            f"binding report image_name {binding.get('image_name')!r} != "
            f"{expected_image_name!r}"
        )
    builder_id = binding.get("builder_id")
    if not isinstance(builder_id, str) or not builder_id.strip():
        fail("binding report builder_id is missing")
    manifest_digest = metadata.get("image_manifest_digest")
    if not isinstance(manifest_digest, str) or not DIGEST_RE.match(manifest_digest):
        fail("verified metadata has no valid image manifest digest")
    if binding.get("image_manifest_digest") != manifest_digest:
        fail("binding report image manifest digest does not match verified metadata")
    try:
        provenance = json.loads(provenance_bytes)
        provenance_builder = provenance["predicate"]["runDetails"]["builder"]["id"]
    except (UnicodeDecodeError, json.JSONDecodeError, KeyError, TypeError) as err:
        fail(f"verified provenance has no builder identity: {err}")
    if provenance_builder != builder_id:
        fail(
            f"binding report builder_id {builder_id!r} != verified provenance "
            f"builder.id {provenance_builder!r}"
        )
    metadata_records = metadata.get("attestations")
    if not isinstance(metadata_records, list) or not metadata_records:
        fail("verified metadata has no attestations list")
    metadata_digests = sorted(
        record.get("statement_digest")
        for record in metadata_records
        if isinstance(record, dict)
    )
    bound_digests = sorted(binding_statement_digests(binding))
    if bound_digests != metadata_digests:
        fail("binding report statement digests do not match verified attestations")


def validate_signature_report(
    report,
    args,
    tag,
    identity,
    source_repository,
    cosign_version,
    release_dir,
    metadata,
):
    expected_fields = {
        "schema": REPORT_SCHEMA,
        "target": args.target,
        "version": args.version,
        "commit": args.commit,
        "tag": tag,
        "repository": args.repository,
        "source_repository": source_repository,
        "image_manifest_digest": metadata.get("image_manifest_digest"),
        "signing_mode": "keyless-github-actions-oidc",
        "certificate_identity": identity,
        "oidc_issuer": DEFAULT_ISSUER,
        "cosign_version": cosign_version,
    }
    for key, expected in expected_fields.items():
        actual = report.get(key)
        if actual != expected:
            fail(f"signing report {key} is {actual!r}, expected {expected!r}")
    signed_at = report.get("signed_at")
    if not isinstance(signed_at, str):
        fail("signing report signed_at is missing")
    try:
        parsed_signed_at = datetime.datetime.fromisoformat(
            signed_at.replace("Z", "+00:00")
        )
    except ValueError:
        fail(f"signing report signed_at is not RFC3339: {signed_at!r}")
    if parsed_signed_at.tzinfo is None:
        fail(f"signing report signed_at has no timezone: {signed_at!r}")

    artifacts = report.get("artifacts")
    if not isinstance(artifacts, dict):
        fail("signing report artifacts field is not an object")
    expected_kinds = set(ARTIFACT_FILES)
    if set(artifacts) != expected_kinds:
        fail(
            f"signing report artifacts keys are {sorted(artifacts)}, "
            f"expected {sorted(expected_kinds)}"
        )
    for kind in sorted(expected_kinds):
        entry = artifacts[kind]
        if not isinstance(entry, dict):
            fail(f"signing report artifact {kind} entry is not an object")
        artifact_template, bundle_template = ARTIFACT_FILES[kind]
        artifact_name = artifact_template.format(target=args.target)
        bundle_name = bundle_template.format(target=args.target)
        artifact_path = os.path.join(release_dir, artifact_name)
        bundle_path = os.path.join(release_dir, bundle_name)
        if entry.get("path") != artifact_name:
            fail(
                f"signing report {kind} path is {entry.get('path')!r}, "
                f"expected {artifact_name!r}"
            )
        if entry.get("sha256") != sha256_file(artifact_path):
            fail(f"signing report {kind} artifact SHA-256 does not match {artifact_name}")
        if entry.get("bundle") != bundle_name:
            fail(
                f"signing report {kind} bundle is {entry.get('bundle')!r}, "
                f"expected {bundle_name!r}"
            )
        if entry.get("bundle_sha256") != sha256_file(bundle_path):
            fail(f"signing report {kind} bundle SHA-256 does not match {bundle_name}")
        bundle_size = os.path.getsize(bundle_path)
        if entry.get("bundle_size") != bundle_size:
            fail(
                f"signing report {kind} bundle size is {entry.get('bundle_size')!r}, "
                f"expected {bundle_size}"
            )


def verify_cosign_artifacts(
    cosign, release_dir, target, identity, trusted_root=""
):
    for kind in sorted(ARTIFACT_FILES):
        artifact_template, bundle_template = ARTIFACT_FILES[kind]
        artifact_path = os.path.join(
            release_dir, artifact_template.format(target=target)
        )
        bundle_path = os.path.join(release_dir, bundle_template.format(target=target))
        command = [
            cosign,
            "verify-blob",
            "--bundle",
            bundle_path,
            "--certificate-identity",
            identity,
            "--certificate-oidc-issuer",
            DEFAULT_ISSUER,
        ]
        if trusted_root:
            command += ["--trusted-root", trusted_root]
        command.append(artifact_path)
        proc = run_cosign(command)
        if proc.returncode != 0:
            fail(
                f"cosign verification failed for {kind}: "
                f"{proc.stderr.strip()[:1000] or proc.stdout.strip()[:1000]}"
            )


def verify_release(args):
    tag, identity, source_repository = normalized_args(args)
    release_dir = args.release_dir
    expected_files = expected_release_files(args.target)
    verify_checksums(release_dir, expected_files)

    cosign_version = check_cosign_version(
        args.cosign, args.expected_cosign_version
    )
    metadata_path = os.path.join(release_dir, f"{args.target}.metadata.json")
    binding_path = os.path.join(release_dir, f"{args.target}.binding.json")
    report_path = os.path.join(release_dir, f"{args.target}.signatures.json")
    sbom_path = os.path.join(release_dir, f"{args.target}.sbom.spdx.json")
    provenance_path = os.path.join(
        release_dir, f"{args.target}.provenance.json"
    )
    tar_path = os.path.join(release_dir, f"{args.target}.oci.tar")

    metadata = parse_json_file(metadata_path, "release metadata")
    binding = parse_json_file(binding_path, "binding report")
    report = parse_json_file(report_path, "signing report")

    verifier = load_oci_verifier()
    with tempfile.TemporaryDirectory() as workdir:
        oci_dir = os.path.join(workdir, "oci")
        safe_extract_oci_tar(tar_path, oci_dir)
        recomputed_meta = os.path.join(workdir, "metadata.json")
        recomputed_sbom = os.path.join(workdir, "sbom.json")
        recomputed_provenance = os.path.join(workdir, "provenance.json")
        verifier_args = argparse.Namespace(
            oci_dir=oci_dir,
            target=args.target,
            version=args.version,
            commit=args.commit,
            build_date=args.build_date,
            platform=args.platform,
            source_repository=source_repository,
            metadata_out=recomputed_meta,
            sbom_out=recomputed_sbom,
            provenance_out=recomputed_provenance,
        )
        try:
            with contextlib.redirect_stdout(io.StringIO()):
                verifier.verify(verifier_args)
        except Exception as err:
            fail(f"OCI layout verification failed: {err}")

        recomputed_metadata = parse_json_file(
            recomputed_meta, "recomputed metadata"
        )
        if recomputed_metadata != metadata:
            fail("release metadata does not match the verified OCI layout")
        try:
            with open(recomputed_sbom, "rb") as handle:
                recomputed_sbom_bytes = handle.read()
            with open(recomputed_provenance, "rb") as handle:
                recomputed_provenance_bytes = handle.read()
            with open(sbom_path, "rb") as handle:
                supplied_sbom_bytes = handle.read()
            with open(provenance_path, "rb") as handle:
                supplied_provenance_bytes = handle.read()
        except OSError as err:
            fail(f"read SBOM/provenance files: {err}")
        if supplied_sbom_bytes != recomputed_sbom_bytes:
            fail("standalone SBOM does not match the OCI attested raw bytes")
        if supplied_provenance_bytes != recomputed_provenance_bytes:
            fail("standalone provenance does not match the OCI attested raw bytes")

    validate_binding(
        binding,
        recomputed_metadata,
        recomputed_provenance_bytes,
        args.target,
        args.version,
    )
    validate_signature_report(
        report,
        args,
        tag,
        identity,
        source_repository,
        cosign_version,
        release_dir,
        recomputed_metadata,
    )
    for kind in sorted(ARTIFACT_FILES):
        _, bundle_template = ARTIFACT_FILES[kind]
        validate_bundle_structure(
            os.path.join(release_dir, bundle_template.format(target=args.target)),
            f"{kind} signature bundle",
        )

    verify_cosign_artifacts(
        args.cosign,
        release_dir,
        args.target,
        identity,
        args.trusted_root,
    )
    return {
        "verified": True,
        "target": args.target,
        "version": args.version,
        "commit": args.commit,
        "image_manifest_digest": recomputed_metadata["image_manifest_digest"],
        "certificate_identity": identity,
        "oidc_issuer": DEFAULT_ISSUER,
        "cosign_version": cosign_version,
        "signed_artifacts": sorted(
            ARTIFACT_FILES[kind][0].format(target=args.target)
            for kind in ARTIFACT_FILES
        ),
        "checksums_verified": len(expected_files),
    }


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--release-dir", required=True)
    parser.add_argument("--target", required=True, choices=TARGETS)
    parser.add_argument("--version", required=True)
    parser.add_argument("--commit", required=True)
    parser.add_argument("--build-date", required=True)
    parser.add_argument("--repository", default=DEFAULT_REPOSITORY)
    parser.add_argument("--workflow", default=DEFAULT_WORKFLOW)
    parser.add_argument("--tag", default="")
    parser.add_argument("--platform", default="linux/amd64")
    parser.add_argument("--issuer", default=DEFAULT_ISSUER)
    parser.add_argument("--cosign", default="cosign")
    parser.add_argument(
        "--cosign-version", dest="expected_cosign_version", default=DEFAULT_COSIGN_VERSION
    )
    parser.add_argument("--trusted-root", default="")
    args = parser.parse_args(argv)
    try:
        summary = verify_release(args)
    except SignedReleaseVerificationError as err:
        print(f"verify-signed-release: {err}", file=sys.stderr)
        return 1
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
