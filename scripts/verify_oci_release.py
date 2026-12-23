#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Verify a Relay OCI release artifact without rebuilding it.

The script resolves the single platform image manifest inside an OCI layout,
records every identity digest, checks that BuildKit SBOM/provenance
attestations are bound to that manifest and carry the image as their in-toto
subject, extracts the Relay binary from the image layers, and asserts its
--version output matches the requested release metadata.

It is release tooling only; it never publishes or modifies the artifact.
Exported attestation files are written from the original OCI blob bytes, so
their SHA-256 digests equal the recorded statement digests.
"""

import argparse
import datetime
import gzip
import hashlib
import io
import json
import os
import re
import subprocess
import sys
import tarfile
import tempfile

BINARY_NAMES = {
    "api": "relay-api",
    "worker": "relay-worker",
    "scheduler": "relay-scheduler",
    "backup": "relay-backup",
}

VERSION_RE = re.compile(
    r"^(?P<command>\S+) version (?P<version>\S+) "
    r"\(commit (?P<commit>\S+), built (?P<built>\S+)\)$"
)
DIGEST_RE = re.compile(r"^sha256:(?P<hex>[a-f0-9]{64})$")
REPOSITORY_RE = re.compile(
    r"^https://github\.com/(?P<owner>[A-Za-z0-9_.-]+)/(?P<repo>[A-Za-z0-9_.-]+)$"
)
DEFAULT_SOURCE_REPOSITORY = "https://github.com/theakinwande/relay"

# Bounds for untrusted release archives. A Relay image is tens of MiB; these
# leave generous headroom while preventing unbounded reads.
MAX_BLOB_BYTES = 256 * 1024 * 1024
MAX_BINARY_BYTES = 64 * 1024 * 1024
MAX_INDEX_DEPTH = 8
MAX_ATTESTATION_LAYERS = 16

GZIP_LAYER_TYPES = {
    "application/vnd.oci.image.layer.v1.tar+gzip",
    "application/vnd.docker.image.rootfs.diff.tar.gzip",
}
TAR_LAYER_TYPES = {
    "application/vnd.oci.image.layer.v1.tar",
    "application/vnd.docker.image.rootfs.diff.tar",
}


class VerificationError(Exception):
    """Expected invalid-artifact or verification failure."""


def fail(message):
    raise VerificationError(message)


def sha256_bytes(data):
    return "sha256:" + hashlib.sha256(data).hexdigest()


def normalize_source_repository(value, label="source repository"):
    """Canonicalize the GitHub repository URL BuildKit records.

    ``actions/checkout`` configures its remote without a trailing ``.git``
    while local clones commonly include it. Both identify the same repository;
    every other difference is rejected.
    """
    if not isinstance(value, str):
        fail(f"{label} is not a string: {value!r}")
    normalized = value.strip()
    if normalized.endswith("/"):
        fail(f"{label} must not have a trailing slash: {value!r}")
    if normalized.endswith(".git"):
        normalized = normalized[:-4]
    if not REPOSITORY_RE.match(normalized):
        fail(
            f"{label} must be an https://github.com/<owner>/<repo> URL: "
            f"{value!r}"
        )
    return normalized


def parse_digest(digest):
    if not isinstance(digest, str):
        fail("digest is not a string")
    match = DIGEST_RE.match(digest)
    if not match:
        fail(f"unsupported or malformed digest: {digest!r}")
    return match.group("hex")


def read_blob(oci_dir, digest, max_bytes=MAX_BLOB_BYTES):
    hex_digest = parse_digest(digest)
    path = os.path.join(oci_dir, "blobs", "sha256", hex_digest)
    try:
        size = os.stat(path).st_size
    except OSError as err:
        fail(f"read blob {digest}: {err}")
    if size > max_bytes:
        fail(f"blob {digest} is {size} bytes, exceeding the {max_bytes}-byte limit")
    try:
        with open(path, "rb") as handle:
            data = handle.read(max_bytes + 1)
    except OSError as err:
        fail(f"read blob {digest}: {err}")
    if len(data) > max_bytes:
        fail(f"blob {digest} exceeds the {max_bytes}-byte limit")
    if sha256_bytes(data) != digest:
        fail(f"blob content does not match its digest: {digest}")
    return data


def load_blob_json(oci_dir, digest):
    raw = read_blob(oci_dir, digest)
    try:
        return json.loads(raw)
    except json.JSONDecodeError as err:
        fail(f"blob {digest} is not valid JSON: {err}")


def atomic_write(path, data):
    """Write data to path atomically so failures never leave partial files."""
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


def collect_manifests(oci_dir, descriptor, manifests, depth=0):
    if depth > MAX_INDEX_DEPTH:
        fail(f"OCI index nesting exceeds {MAX_INDEX_DEPTH} levels")
    if not isinstance(descriptor, dict) or "digest" not in descriptor:
        fail("malformed OCI descriptor")
    media_type = descriptor.get("mediaType", "")
    if "index" in media_type:
        index = load_blob_json(oci_dir, descriptor["digest"])
        children = index.get("manifests")
        if not isinstance(children, list):
            fail(f"OCI index {descriptor['digest']} has no manifests list")
        for child in children:
            collect_manifests(oci_dir, child, manifests, depth + 1)
    else:
        manifests.append(descriptor)


def open_layer_stream(layer, data):
    media_type = layer.get("mediaType", "")
    if media_type in GZIP_LAYER_TYPES:
        return gzip.GzipFile(fileobj=io.BytesIO(data)), "gzip"
    if media_type in TAR_LAYER_TYPES:
        return io.BytesIO(data), "tar"
    fail(f"unsupported OCI layer compression/media type: {media_type!r}")


def extract_binary(oci_dir, manifest, binary_name):
    target = f"usr/local/bin/{binary_name}"
    found = None
    layers = manifest.get("layers")
    if not isinstance(layers, list):
        fail("image manifest has no layers list")
    for layer in layers:
        data = read_blob(oci_dir, layer["digest"])
        stream, _ = open_layer_stream(layer, data)
        try:
            with tarfile.open(fileobj=stream, mode="r:") as archive:
                for member in archive.getmembers():
                    name = member.name
                    while name.startswith("./"):
                        name = name[2:]
                    if name == target and member.isfile():
                        if member.size > MAX_BINARY_BYTES:
                            fail(
                                f"{target} is {member.size} bytes, exceeding the "
                                f"{MAX_BINARY_BYTES}-byte limit"
                            )
                        found = archive.extractfile(member).read()
        except (tarfile.TarError, gzip.BadGzipFile, EOFError, OSError) as err:
            fail(f"layer {layer['digest']} is not a readable tar archive: {err}")
        finally:
            stream.close()
    if found is None:
        fail(f"{target} not found in image layers")
    return found


def parse_timestamp(value, label):
    try:
        parsed = datetime.datetime.fromisoformat(value.replace("Z", "+00:00"))
    except (TypeError, ValueError):
        fail(f"{label} is not RFC3339: {value!r}")
    if parsed.tzinfo is None:
        fail(f"{label} has no timezone: {value!r}")
    return parsed


def validate_subject(statement, image_manifest_digest):
    subjects = statement.get("subject")
    if not isinstance(subjects, list) or not subjects:
        fail(
            "attestation statement has no subject; run "
            "scripts/bind_oci_attestations.py before verification"
        )
    expected = parse_digest(image_manifest_digest)
    for subject in subjects:
        digest = subject.get("digest") if isinstance(subject, dict) else None
        if isinstance(digest, dict) and digest.get("sha256") == expected:
            return
    fail(f"attestation subject does not reference image manifest {image_manifest_digest}")


def validate_builder(statement):
    predicate = statement.get("predicate")
    run_details = predicate.get("runDetails") if isinstance(predicate, dict) else None
    builder = run_details.get("builder") if isinstance(run_details, dict) else None
    builder_id = builder.get("id") if isinstance(builder, dict) else ""
    if not isinstance(builder_id, str) or not builder_id.strip():
        fail("provenance builder.id is empty; bind a defensible builder identity")


def validate_provenance(statement, args, source_repository):
    predicate = statement.get("predicate")
    if not isinstance(predicate, dict):
        fail("provenance statement has no predicate object")
    build_definition = predicate.get("buildDefinition")
    if not isinstance(build_definition, dict):
        fail("provenance statement has no buildDefinition object")
    external = build_definition.get("externalParameters")
    request = external.get("request") if isinstance(external, dict) else None
    request_args = request.get("args") if isinstance(request, dict) else None
    if not isinstance(request_args, dict):
        fail("provenance buildDefinition has no request arguments")

    expected_epoch = str(int(parse_timestamp(args.build_date, "build date").timestamp()))
    expected_args = {
        "build-arg:VERSION": args.version,
        "build-arg:COMMIT": args.commit,
        "build-arg:BUILD_DATE": args.build_date,
        "build-arg:SOURCE_DATE_EPOCH": expected_epoch,
        "target": args.target,
    }
    for key, expected in expected_args.items():
        actual = request_args.get(key)
        if actual != expected:
            fail(f"provenance build argument {key!r} is {actual!r}, expected {expected!r}")

    run_details = predicate.get("runDetails")
    metadata = run_details.get("metadata") if isinstance(run_details, dict) else None
    buildkit_metadata = (
        metadata.get("buildkit_metadata") if isinstance(metadata, dict) else None
    )
    vcs = buildkit_metadata.get("vcs") if isinstance(buildkit_metadata, dict) else None
    if not isinstance(vcs, dict):
        fail("provenance is missing BuildKit VCS source metadata")
    if vcs.get("revision") != args.commit:
        fail(
            f"provenance VCS revision {vcs.get('revision')!r} != "
            f"expected commit {args.commit!r}"
        )
    actual_source = vcs.get("source")
    try:
        normalized_source = normalize_source_repository(
            actual_source, "provenance VCS source"
        )
    except VerificationError:
        raise
    if normalized_source != source_repository:
        fail(
            f"provenance VCS source {actual_source!r} != "
            f"expected repository {source_repository!r}"
        )


def verify(args):
    source_repository = normalize_source_repository(args.source_repository)
    try:
        os_name, arch = args.platform.split("/", 1)
    except ValueError:
        fail(f"invalid platform {args.platform!r}; expected os/arch")
    if not os_name or not arch:
        fail(f"invalid platform {args.platform!r}; expected os/arch")

    output_paths = [args.metadata_out, args.sbom_out, args.provenance_out]
    if len({os.path.abspath(p) for p in output_paths}) != len(output_paths):
        fail("metadata, SBOM, and provenance output paths must be distinct")

    index_path = os.path.join(args.oci_dir, "index.json")
    try:
        with open(index_path, "rb") as handle:
            index_bytes = handle.read()
        index = json.loads(index_bytes)
    except (OSError, json.JSONDecodeError) as err:
        fail(f"read OCI index: {err}")
    if not isinstance(index.get("manifests"), list):
        fail("OCI index has no manifests list")

    manifests = []
    for descriptor in index["manifests"]:
        collect_manifests(args.oci_dir, descriptor, manifests)

    images = [
        m
        for m in manifests
        if m.get("annotations", {}).get("vnd.docker.reference.type") != "attestation-manifest"
    ]
    attestations = [
        m
        for m in manifests
        if m.get("annotations", {}).get("vnd.docker.reference.type") == "attestation-manifest"
    ]
    if len(images) != 1:
        fail(f"expected exactly one image manifest, found {len(images)}")

    image_manifest_digest = images[0]["digest"]
    manifest = load_blob_json(args.oci_dir, image_manifest_digest)
    if not isinstance(manifest.get("config"), dict) or "digest" not in manifest["config"]:
        fail("image manifest has no config descriptor")
    config_digest = manifest["config"]["digest"]
    config = load_blob_json(args.oci_dir, config_digest)
    if (config.get("os"), config.get("architecture")) != (os_name, arch):
        fail(
            f"image platform is {config.get('os')}/{config.get('architecture')}, "
            f"expected {args.platform}"
        )

    attestation_records = []
    statement_bytes = {}
    for descriptor in attestations:
        annotations = descriptor.get("annotations", {})
        if annotations.get("vnd.docker.reference.digest") != image_manifest_digest:
            fail("attestation manifest is not bound to the image manifest")
        attestation = load_blob_json(args.oci_dir, descriptor["digest"])
        layers = attestation.get("layers")
        if not isinstance(layers, list) or len(layers) > MAX_ATTESTATION_LAYERS:
            fail(f"attestation manifest has an invalid layer count (max {MAX_ATTESTATION_LAYERS})")
        for layer in layers:
            raw = read_blob(args.oci_dir, layer["digest"])
            try:
                statement = json.loads(raw)
            except json.JSONDecodeError as err:
                fail(f"attestation {layer['digest']} is not valid JSON: {err}")
            if not isinstance(statement, dict):
                fail(f"attestation {layer['digest']} is not a JSON object")
            predicate = statement.get("predicateType", "")
            if predicate.startswith("https://spdx.dev/"):
                kind = "sbom"
            elif predicate.startswith("https://slsa.dev/provenance/"):
                kind = "provenance"
                validate_builder(statement)
                validate_provenance(statement, args, source_repository)
            else:
                fail(f"unsupported attestation predicate type: {predicate!r}")
            validate_subject(statement, image_manifest_digest)
            if kind in statement_bytes:
                fail(f"duplicate {kind} attestation in release artifact")
            statement_bytes[kind] = raw
            attestation_records.append(
                {
                    "kind": kind,
                    "statement_digest": layer["digest"],
                    "predicate_type": predicate,
                    "subject": statement.get("subject", []),
                }
            )

    if sorted(statement_bytes) != ["provenance", "sbom"]:
        fail(f"expected SBOM and provenance attestations, found {sorted(statement_bytes)}")

    binary_name = BINARY_NAMES[args.target]
    binary = extract_binary(args.oci_dir, manifest, binary_name)
    with tempfile.TemporaryDirectory() as tmp:
        binary_path = os.path.join(tmp, binary_name)
        with open(binary_path, "wb") as handle:
            handle.write(binary)
        os.chmod(binary_path, 0o755)
        try:
            result = subprocess.run(
                [binary_path, "--version"],
                capture_output=True,
                text=True,
                timeout=15,
                env={"PATH": "/usr/bin:/bin"},
            )
        except (OSError, subprocess.TimeoutExpired) as err:
            fail(f"execute {binary_name} --version: {err}")
    if result.returncode != 0:
        fail(f"{binary_name} --version exited {result.returncode}: {result.stderr.strip()}")

    match = VERSION_RE.match(result.stdout.strip())
    if not match:
        fail(f"unexpected version output: {result.stdout!r}")
    if match.group("command") != binary_name:
        fail(f"version command {match.group('command')!r} != {binary_name!r}")
    if match.group("version") != args.version:
        fail(f"binary version {match.group('version')!r} != {args.version!r}")
    if match.group("commit") != args.commit:
        fail(f"binary commit {match.group('commit')!r} != {args.commit!r}")
    if match.group("built") != args.build_date:
        fail(f"binary build date {match.group('built')!r} != {args.build_date!r}")
    parse_timestamp(match.group("built"), "binary build date")

    metadata = {
        "target": args.target,
        "binary": binary_name,
        "platform": args.platform,
        "version": args.version,
        "commit": args.commit,
        "build_date": args.build_date,
        "binary_version_output": result.stdout.strip(),
        "oci_index_json_sha256": sha256_bytes(index_bytes),
        "image_manifest_digest": image_manifest_digest,
        "config_digest": config_digest,
        "layer_digests": [layer["digest"] for layer in manifest.get("layers", [])],
        "attestations": attestation_records,
        "source_repository": source_repository,
        "scan_input": "oci-layout",
        "scan_input_image_manifest_digest": image_manifest_digest,
    }
    metadata_bytes = (json.dumps(metadata, indent=2) + "\n").encode()

    # All validation succeeded; publish outputs atomically.
    atomic_write(args.sbom_out, statement_bytes["sbom"])
    atomic_write(args.provenance_out, statement_bytes["provenance"])
    atomic_write(args.metadata_out, metadata_bytes)
    print(
        json.dumps(
            {
                key: metadata[key]
                for key in ("target", "platform", "version", "commit", "image_manifest_digest", "config_digest")
            },
            indent=2,
        )
    )


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--oci-dir", required=True)
    parser.add_argument("--target", required=True, choices=sorted(BINARY_NAMES))
    parser.add_argument("--version", required=True)
    parser.add_argument("--commit", required=True)
    parser.add_argument("--build-date", required=True)
    parser.add_argument("--platform", default="linux/amd64")
    parser.add_argument(
        "--source-repository", default=DEFAULT_SOURCE_REPOSITORY
    )
    parser.add_argument("--metadata-out", required=True)
    parser.add_argument("--sbom-out", required=True)
    parser.add_argument("--provenance-out", required=True)
    args = parser.parse_args(argv)
    try:
        verify(args)
    except VerificationError as err:
        print(f"verify-oci-release: {err}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
