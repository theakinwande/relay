#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Sign verified Relay release artifacts with Cosign keyless OIDC.

The workflow runs this only inside GitHub Actions with ``id-token: write``.
Signing uses the ambient GitHub Actions OIDC token through Cosign's
``github-actions`` provider; no key, token, or credential is accepted as a
command-line option and no private key is stored or generated.

Before signing, the exact release artifact files are re-verified against the
OCI layout and metadata produced by the build/verify jobs. The signer refuses
to run outside GitHub Actions, requires the workflow to run on the exact
annotated tag ref at the requested commit in the requested repository, and
pins the expected certificate identity and OIDC issuer. The OCI tar, raw SBOM
statement, and raw provenance statement are each signed with Cosign
``sign-blob`` and immediately verified offline against that identity/issuer.
A signature report records artifact and bundle digests.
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
DEFAULT_WORKFLOW = "release.yml"
DEFAULT_COSIGN_VERSION = "v3.1.7"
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
MAX_TAR_MEMBERS = 100000
MAX_TAR_FILE_BYTES = 512 * 1024 * 1024
MAX_TAR_TOTAL_BYTES = 2 * 1024 * 1024 * 1024
COSIGN_TIMEOUT_SECONDS = 300


class SigningError(Exception):
    """Expected failure while validating or signing release artifacts."""


def fail(message):
    raise SigningError(message)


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


def atomic_write(path, data):
    directory = os.path.dirname(os.path.abspath(path))
    os.makedirs(directory, exist_ok=True)
    handle = tempfile.NamedTemporaryFile(dir=directory, prefix=".tmp-", delete=False)
    tmp = handle.name
    try:
        with handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def load_verifier():
    path = os.path.join(SCRIPT_DIR, "verify_oci_release.py")
    spec = importlib.util.spec_from_file_location("verify_oci_release", path)
    if spec is None or spec.loader is None:
        fail(f"cannot load verifier from {path}")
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


def validate_identity_inputs(args):
    if not REPOSITORY_RE.match(args.repository):
        fail(f"invalid GitHub repository {args.repository!r}; expected owner/name")
    if not WORKFLOW_RE.match(args.workflow):
        fail(f"invalid workflow name {args.workflow!r}")
    if not VERSION_RE.match(args.version):
        fail(f"invalid release version {args.version!r}")
    if args.tag != "v" + args.version:
        fail(f"tag {args.tag!r} must equal 'v' + version ({'v' + args.version!r})")
    if not COMMIT_RE.match(args.commit):
        fail(f"commit must be a full lowercase 40-hex SHA: {args.commit!r}")
    if args.issuer != DEFAULT_ISSUER:
        fail(
            f"GitHub Actions keyless signing requires OIDC issuer "
            f"{DEFAULT_ISSUER!r}, got {args.issuer!r}"
        )
    ref = f"refs/tags/{args.tag}"
    identity = (
        f"https://github.com/{args.repository}/.github/workflows/"
        f"{args.workflow}@{ref}"
    )
    source_repository = f"https://github.com/{args.repository}"
    return identity, ref, source_repository


def validate_github_environment(args, ref):
    if os.environ.get("GITHUB_ACTIONS") != "true":
        fail(
            "keyless signing requires GitHub Actions OIDC (GITHUB_ACTIONS=true); "
            "refusing to sign outside GitHub Actions"
        )
    expected = {
        "GITHUB_REPOSITORY": args.repository,
        "GITHUB_SHA": args.commit,
        "GITHUB_REF": ref,
        "GITHUB_REF_TYPE": "tag",
        "GITHUB_REF_NAME": args.tag,
        "GITHUB_WORKFLOW_REF": (
            f"{args.repository}/.github/workflows/{args.workflow}@{ref}"
        ),
    }
    for key, wanted in expected.items():
        actual = os.environ.get(key)
        if actual != wanted:
            fail(
                f"GitHub Actions environment mismatch for {key}: "
                f"got {actual!r}, expected {wanted!r}"
            )
    server = os.environ.get("GITHUB_SERVER_URL")
    if server and server != "https://github.com":
        fail(f"unsupported GitHub server URL for keyless signing: {server!r}")
    for key in ("ACTIONS_ID_TOKEN_REQUEST_URL", "ACTIONS_ID_TOKEN_REQUEST_TOKEN"):
        if not os.environ.get(key):
            fail(
                f"{key} is unset; the signing job must have id-token: write "
                "and run inside GitHub Actions"
            )


def layout_file_hashes(root):
    if os.path.islink(root) or not os.path.isdir(root):
        fail(f"OCI layout directory is missing or a symlink: {root}")
    hashes = {}
    for dirpath, dirnames, filenames in os.walk(root):
        for name in dirnames:
            full = os.path.join(dirpath, name)
            if os.path.islink(full):
                fail(f"OCI layout contains a symlinked directory: {full}")
        for name in filenames:
            full = os.path.join(dirpath, name)
            try:
                info = os.lstat(full)
            except OSError as err:
                fail(f"inspect OCI layout entry {full}: {err}")
            if not stat.S_ISREG(info.st_mode):
                fail(f"OCI layout contains a non-regular file: {full}")
            rel = os.path.relpath(full, root).replace(os.sep, "/")
            hashes[rel] = sha256_file(full)
    return hashes


def tar_file_hashes(path):
    hashes = {}
    total = 0
    members = 0
    try:
        with tarfile.open(path, "r:*") as archive:
            for member in archive:
                members += 1
                if members > MAX_TAR_MEMBERS:
                    fail(f"release tar exceeds the {MAX_TAR_MEMBERS}-member limit")
                name = member.name
                if name.startswith("./"):
                    name = name[2:]
                if name in ("", "."):
                    continue
                if name.startswith("/") or ".." in name.split("/"):
                    fail(f"release tar contains an unsafe path: {member.name!r}")
                if member.isdir():
                    continue
                if not member.isfile():
                    fail(f"release tar contains a non-regular entry: {member.name!r}")
                if member.size > MAX_TAR_FILE_BYTES:
                    fail(f"release tar entry {name!r} exceeds the size limit")
                total += member.size
                if total > MAX_TAR_TOTAL_BYTES:
                    fail("release tar exceeds the total size limit")
                if name in hashes:
                    fail(f"release tar contains duplicate entry: {name!r}")
                handle = archive.extractfile(member)
                if handle is None:
                    fail(f"cannot read release tar entry {name!r}")
                digest = hashlib.sha256()
                for chunk in iter(lambda: handle.read(1024 * 1024), b""):
                    digest.update(chunk)
                hashes[name] = digest.hexdigest()
    except SigningError:
        raise
    except (OSError, tarfile.TarError) as err:
        fail(f"read release tar {path}: {err}")
    if not hashes:
        fail(f"release tar {path} contains no regular files")
    return hashes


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


def verify_inputs(args, identity, source_repository, workdir):
    metadata_path = os.path.join(args.dist_dir, f"{args.target}.metadata.json")
    sbom_path = os.path.join(args.dist_dir, f"{args.target}.sbom.spdx.json")
    provenance_path = os.path.join(args.dist_dir, f"{args.target}.provenance.json")
    binding_path = os.path.join(args.dist_dir, f"{args.target}.binding.json")
    for path, label in (
        (metadata_path, "metadata"),
        (sbom_path, "SBOM"),
        (provenance_path, "provenance"),
        (binding_path, "binding report"),
    ):
        require_regular_file(path, f"required release {label}")

    try:
        with open(metadata_path, "rb") as handle:
            metadata = json.loads(handle.read())
        with open(binding_path, "rb") as handle:
            binding = json.loads(handle.read())
    except (OSError, json.JSONDecodeError) as err:
        fail(f"read release metadata/binding: {err}")
    if not isinstance(metadata, dict):
        fail("release metadata is not a JSON object")
    if not isinstance(binding, dict):
        fail("release binding report is not a JSON object")

    expected_image_name = f"{IMAGE_NAMES[args.target]}:{args.version}"
    if binding.get("image_name") != expected_image_name:
        fail(
            f"binding report image_name {binding.get('image_name')!r} != "
            f"{expected_image_name!r}"
        )
    builder_id = binding.get("builder_id")
    if not isinstance(builder_id, str) or not builder_id.strip():
        fail("binding report builder_id is missing")

    verifier = load_verifier()
    recomputed_meta = os.path.join(workdir, "metadata.json")
    recomputed_sbom = os.path.join(workdir, "sbom.json")
    recomputed_provenance = os.path.join(workdir, "provenance.json")
    verifier_args = argparse.Namespace(
        oci_dir=args.oci_dir,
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
        fail(f"release layout verification failed: {err}")

    try:
        with open(recomputed_meta, "rb") as handle:
            recomputed = json.loads(handle.read())
        with open(recomputed_sbom, "rb") as handle:
            recomputed_sbom_bytes = handle.read()
        with open(recomputed_provenance, "rb") as handle:
            recomputed_provenance_bytes = handle.read()
        with open(sbom_path, "rb") as handle:
            supplied_sbom_bytes = handle.read()
        with open(provenance_path, "rb") as handle:
            supplied_provenance_bytes = handle.read()
    except (OSError, json.JSONDecodeError) as err:
        fail(f"read recomputed verification outputs: {err}")

    if recomputed != metadata:
        fail("release metadata does not match the OCI layout being signed")
    if metadata.get("source_repository") != source_repository:
        fail(
            f"metadata source_repository {metadata.get('source_repository')!r} != "
            f"{source_repository!r}"
        )
    if supplied_sbom_bytes != recomputed_sbom_bytes:
        fail("standalone SBOM file does not match the OCI layout statement bytes")
    if supplied_provenance_bytes != recomputed_provenance_bytes:
        fail("standalone provenance file does not match the OCI layout statement bytes")

    try:
        provenance = json.loads(recomputed_provenance_bytes)
        provenance_builder = provenance["predicate"]["runDetails"]["builder"]["id"]
    except (json.JSONDecodeError, KeyError, TypeError) as err:
        fail(f"recomputed provenance has no builder identity: {err}")
    if provenance_builder != builder_id:
        fail(
            f"binding report builder_id {builder_id!r} != provenance builder.id "
            f"{provenance_builder!r}"
        )

    image_manifest_digest = metadata.get("image_manifest_digest")
    if binding.get("image_manifest_digest") != image_manifest_digest:
        fail("binding report image manifest digest does not match metadata")
    bound_digests = sorted(binding_statement_digests(binding))
    metadata_records = metadata.get("attestations")
    if not isinstance(metadata_records, list) or not metadata_records:
        fail("release metadata has no attestations list")
    metadata_digests = sorted(
        record.get("statement_digest")
        for record in metadata_records
        if isinstance(record, dict)
    )
    if bound_digests != metadata_digests:
        fail("binding report statement digests do not match verified attestations")

    tar_path = os.path.join(args.dist_dir, f"{args.target}.oci.tar")
    require_regular_file(tar_path, "required OCI release tar")
    if tar_file_hashes(tar_path) != layout_file_hashes(args.oci_dir):
        fail("release tar contents do not match the verified OCI layout")

    return {
        "oci": (tar_path, f"{args.target}.oci.tar.sigstore.json"),
        "sbom": (sbom_path, f"{args.target}.sbom.spdx.json.sigstore.json"),
        "provenance": (
            provenance_path,
            f"{args.target}.provenance.json.sigstore.json",
        ),
    }, image_manifest_digest


def verify_bundle_structure(path):
    require_regular_file(path, "cosign bundle")
    try:
        with open(path, "rb") as handle:
            bundle = json.load(handle)
    except (OSError, json.JSONDecodeError) as err:
        fail(f"cosign bundle {path} is not valid JSON: {err}")
    if not isinstance(bundle, dict):
        fail(f"cosign bundle {path} is not a JSON object")
    media_type = bundle.get("mediaType", "")
    if not isinstance(media_type, str) or not media_type.startswith(
        "application/vnd.dev.sigstore.bundle"
    ):
        fail(f"cosign bundle {path} has unexpected media type {media_type!r}")
    if not bundle.get("messageSignature") or not bundle.get("verificationMaterial"):
        fail(f"cosign bundle {path} is missing signature or verification material")


def sign(args):
    identity, ref, source_repository = validate_identity_inputs(args)
    validate_github_environment(args, ref)
    cosign_version = check_cosign_version(args.cosign, args.expected_cosign_version)

    report_path = args.report_out or os.path.join(
        args.dist_dir, f"{args.target}.signatures.json"
    )
    if os.path.lexists(report_path):
        fail(f"refusing to overwrite existing signing report: {report_path}")

    created_bundles = []
    try:
        with tempfile.TemporaryDirectory() as workdir:
            artifacts, image_manifest_digest = verify_inputs(
                args, identity, source_repository, workdir
            )

        signed = {}
        for kind, (artifact_path, bundle_name) in artifacts.items():
            require_regular_file(artifact_path, f"{kind} artifact")
            bundle_path = os.path.join(args.dist_dir, bundle_name)
            if os.path.lexists(bundle_path):
                fail(f"refusing to overwrite existing signature bundle: {bundle_path}")
            sign_proc = run_cosign(
                [
                    args.cosign,
                    "sign-blob",
                    "--yes",
                    "--oidc-provider",
                    "github-actions",
                    "--oidc-client-id",
                    "sigstore",
                    "--bundle",
                    bundle_path,
                    artifact_path,
                ]
            )
            if os.path.lexists(bundle_path):
                created_bundles.append(bundle_path)
            if sign_proc.returncode != 0:
                fail(
                    f"cosign sign-blob failed for {kind}: "
                    f"{sign_proc.stderr.strip()[:1000] or sign_proc.stdout.strip()[:1000]}"
                )
            if bundle_path not in created_bundles:
                fail(f"cosign sign-blob did not write a bundle for {kind}")
            verify_bundle_structure(bundle_path)

            verify_proc = run_cosign(
                [
                    args.cosign,
                    "verify-blob",
                    "--bundle",
                    bundle_path,
                    "--certificate-identity",
                    identity,
                    "--certificate-oidc-issuer",
                    args.issuer,
                    artifact_path,
                ]
            )
            if verify_proc.returncode != 0:
                fail(
                    f"signature verification failed immediately after signing {kind}: "
                    f"{verify_proc.stderr.strip()[:1000] or verify_proc.stdout.strip()[:1000]}"
                )
            signed[kind] = {
                "path": os.path.basename(artifact_path),
                "sha256": sha256_file(artifact_path),
                "bundle": bundle_name,
                "bundle_sha256": sha256_file(bundle_path),
                "bundle_size": os.path.getsize(bundle_path),
            }

        report = {
            "schema": "relay-signing-report-v1",
            "target": args.target,
            "version": args.version,
            "commit": args.commit,
            "tag": args.tag,
            "repository": args.repository,
            "source_repository": source_repository,
            "image_manifest_digest": image_manifest_digest,
            "signing_mode": "keyless-github-actions-oidc",
            "certificate_identity": identity,
            "oidc_issuer": args.issuer,
            "cosign_version": cosign_version,
            "signed_at": datetime.datetime.now(datetime.timezone.utc)
            .replace(microsecond=0)
            .isoformat()
            .replace("+00:00", "Z"),
            "artifacts": signed,
        }
        atomic_write(report_path, (json.dumps(report, indent=2) + "\n").encode())
        print(json.dumps(report, indent=2))
    except BaseException:
        for bundle_path in created_bundles:
            try:
                os.unlink(bundle_path)
            except OSError:
                pass
        raise


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--dist-dir", required=True)
    parser.add_argument("--oci-dir", required=True)
    parser.add_argument("--target", required=True, choices=TARGETS)
    parser.add_argument("--version", required=True)
    parser.add_argument("--commit", required=True)
    parser.add_argument("--tag", required=True)
    parser.add_argument("--build-date", required=True)
    parser.add_argument("--platform", default="linux/amd64")
    parser.add_argument("--repository", required=True)
    parser.add_argument("--workflow", default=DEFAULT_WORKFLOW)
    parser.add_argument("--issuer", default=DEFAULT_ISSUER)
    parser.add_argument("--cosign", default="cosign")
    parser.add_argument(
        "--cosign-version", dest="expected_cosign_version", default=DEFAULT_COSIGN_VERSION
    )
    parser.add_argument("--report-out", default="")
    args = parser.parse_args(argv)
    try:
        sign(args)
    except SigningError as err:
        print(f"sign-release-artifacts: {err}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
