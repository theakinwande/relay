#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Complete BuildKit attestation identity in an OCI release layout.

BuildKit binds SBOM/provenance attestation manifests to the image manifest
with the ``vnd.docker.reference.digest`` annotation but emits in-toto
statements with an empty ``subject`` array and an empty SLSA ``builder.id``.
Generic in-toto/SLSA consumers cannot associate those statements with an
image from the statement alone.

This tool rewrites only the attestation statements (never the image manifest,
config, or layers):

- sets the in-toto subject to the image manifest digest;
- fills an empty SLSA v1 ``runDetails.builder.id``;
- canonicalizes the modified statement and manifest JSON, stores them as new
  content-addressed blobs, and updates the index descriptors.

All predicates, timestamps, invocation IDs, source metadata, and build
arguments produced by BuildKit are preserved. The resulting attestations are
post-processed, not raw BuildKit output; consumers should verify the recorded
digests. The OCI annotation binding is retained as defense in depth.
"""

import argparse
import hashlib
import json
import os
import re
import sys
import tempfile

DIGEST_RE = re.compile(r"^sha256:(?P<hex>[a-f0-9]{64})$")
MAX_BLOB_BYTES = 256 * 1024 * 1024
MAX_INDEX_DEPTH = 8


class BindingError(Exception):
    """Expected failure while binding attestations."""


def fail(message):
    raise BindingError(message)


def sha256_bytes(data):
    return "sha256:" + hashlib.sha256(data).hexdigest()


def parse_digest(digest):
    match = DIGEST_RE.match(digest) if isinstance(digest, str) else None
    if not match:
        fail(f"unsupported or malformed digest: {digest!r}")
    return match.group("hex")


def read_blob(oci_dir, digest):
    hex_digest = parse_digest(digest)
    path = os.path.join(oci_dir, "blobs", "sha256", hex_digest)
    try:
        size = os.stat(path).st_size
        if size > MAX_BLOB_BYTES:
            fail(f"blob {digest} exceeds the {MAX_BLOB_BYTES}-byte limit")
        with open(path, "rb") as handle:
            data = handle.read()
    except OSError as err:
        fail(f"read blob {digest}: {err}")
    if sha256_bytes(data) != digest:
        fail(f"blob content does not match its digest: {digest}")
    return data


def load_blob_json(oci_dir, digest):
    raw = read_blob(oci_dir, digest)
    try:
        return json.loads(raw)
    except json.JSONDecodeError as err:
        fail(f"blob {digest} is not valid JSON: {err}")


def canonical_json(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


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


def write_blob(oci_dir, data):
    digest = sha256_bytes(data)
    path = os.path.join(oci_dir, "blobs", "sha256", parse_digest(digest))
    if os.path.exists(path):
        if read_blob(oci_dir, digest) != data:
            fail(f"existing blob {digest} has unexpected content")
    else:
        atomic_write(path, data)
    return {"digest": digest, "size": len(data)}


def collect_images(oci_dir, descriptor, images, depth=0):
    if depth > MAX_INDEX_DEPTH:
        fail(f"OCI index nesting exceeds {MAX_INDEX_DEPTH} levels")
    media_type = descriptor.get("mediaType", "")
    if "index" in media_type:
        index = load_blob_json(oci_dir, descriptor["digest"])
        for child in index.get("manifests", []):
            collect_images(oci_dir, child, images, depth + 1)
    elif descriptor.get("annotations", {}).get("vnd.docker.reference.type") != "attestation-manifest":
        images.append(descriptor)


def bind_statement(raw, image_manifest_digest, image_name, builder_id):
    try:
        statement = json.loads(raw)
    except json.JSONDecodeError as err:
        fail(f"attestation statement is not valid JSON: {err}")
    if not isinstance(statement, dict):
        fail("attestation statement is not a JSON object")

    image_hex = parse_digest(image_manifest_digest)
    subject = {"name": image_name, "digest": {"sha256": image_hex}}
    subjects = statement.get("subject")
    if subjects:
        if not isinstance(subjects, list) or not any(
            isinstance(item, dict) and item.get("digest", {}).get("sha256") == image_hex
            for item in subjects
        ):
            fail("existing attestation subject does not reference the release image")
    else:
        statement["subject"] = [subject]

    predicate_type = statement.get("predicateType", "")
    if predicate_type.startswith("https://slsa.dev/provenance/"):
        predicate = statement.setdefault("predicate", {})
        run_details = predicate.setdefault("runDetails", {})
        builder = run_details.setdefault("builder", {})
        if not isinstance(builder, dict):
            fail("provenance runDetails.builder is not an object")
        if not builder.get("id"):
            builder["id"] = builder_id
    return canonical_json(statement)


def process_index(oci_dir, index, image_manifest_digest, image_name, builder_id, report):
    changed = False
    manifests = index.get("manifests")
    if not isinstance(manifests, list):
        fail("OCI index has no manifests list")
    for descriptor in manifests:
        media_type = descriptor.get("mediaType", "")
        if "index" in media_type:
            child = load_blob_json(oci_dir, descriptor["digest"])
            if process_index(oci_dir, child, image_manifest_digest, image_name, builder_id, report):
                new = write_blob(oci_dir, canonical_json(child))
                descriptor.update(new)
                changed = True
        elif descriptor.get("annotations", {}).get("vnd.docker.reference.type") == "attestation-manifest":
            annotations = descriptor.get("annotations", {})
            if annotations.get("vnd.docker.reference.digest") != image_manifest_digest:
                fail("attestation manifest is not bound to the release image manifest")
            attestation = load_blob_json(oci_dir, descriptor["digest"])
            layers = attestation.get("layers")
            if not isinstance(layers, list) or not layers:
                fail("attestation manifest has no statement layers")
            statement_report = []
            for layer in layers:
                raw = read_blob(oci_dir, layer["digest"])
                bound = bind_statement(raw, image_manifest_digest, image_name, builder_id)
                new = write_blob(oci_dir, bound)
                statement_report.append(
                    {
                        "old_statement_digest": layer["digest"],
                        "new_statement_digest": new["digest"],
                    }
                )
                layer.update(new)
            old_manifest = descriptor["digest"]
            new_manifest = write_blob(oci_dir, canonical_json(attestation))
            descriptor.update(new_manifest)
            report["attestations"].append(
                {
                    "image_manifest_digest": image_manifest_digest,
                    "old_attestation_manifest_digest": old_manifest,
                    "new_attestation_manifest_digest": new_manifest["digest"],
                    "statements": statement_report,
                }
            )
            changed = True
    return changed


def bind(args):
    index_path = os.path.join(args.oci_dir, "index.json")
    try:
        with open(index_path, "rb") as handle:
            index = json.loads(handle.read())
    except (OSError, json.JSONDecodeError) as err:
        fail(f"read OCI index: {err}")

    images = []
    for descriptor in index.get("manifests", []):
        collect_images(args.oci_dir, descriptor, images)
    if len(images) != 1:
        fail(f"expected exactly one image manifest, found {len(images)}")
    image_manifest_digest = images[0]["digest"]

    report = {
        "image_name": args.image_name,
        "builder_id": args.builder_id,
        "image_manifest_digest": image_manifest_digest,
        "attestations": [],
    }
    if process_index(args.oci_dir, index, image_manifest_digest, args.image_name, args.builder_id, report):
        atomic_write(index_path, canonical_json(index))
    else:
        fail("no attestation manifests found to bind")
    atomic_write(args.report_out, (json.dumps(report, indent=2) + "\n").encode())
    print(json.dumps(report, indent=2))


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--oci-dir", required=True)
    parser.add_argument("--image-name", required=True)
    parser.add_argument(
        "--builder-id",
        required=True,
        help="SLSA builder identity URI; must describe the actual builder, not an imagined CI run",
    )
    parser.add_argument("--report-out", required=True)
    args = parser.parse_args(argv)
    try:
        bind(args)
    except BindingError as err:
        print(f"bind-oci-attestations: {err}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
