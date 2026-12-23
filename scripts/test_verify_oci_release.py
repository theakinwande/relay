# SPDX-License-Identifier: Apache-2.0
import contextlib
import datetime
import gzip
import hashlib
import importlib.util
import io
import json
import os
import tarfile
import tempfile
import unittest

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
spec = importlib.util.spec_from_file_location(
    "verify_oci_release", os.path.join(SCRIPT_DIR, "verify_oci_release.py")
)
VERIFY = importlib.util.module_from_spec(spec)
spec.loader.exec_module(VERIFY)

VERSION = "0.1.0-rc.1"
COMMIT = "abc1234"
BUILD_DATE = "2026-12-22T00:00:00Z"
VERSION_OUTPUT = f"relay-api version {VERSION} (commit {COMMIT}, built {BUILD_DATE})"


def blob_path(root, digest):
    return os.path.join(root, "blobs", "sha256", digest.split(":", 1)[1])


def write_blob(root, data):
    digest = "sha256:" + hashlib.sha256(data).hexdigest()
    os.makedirs(os.path.dirname(blob_path(root, digest)), exist_ok=True)
    with open(blob_path(root, digest), "wb") as handle:
        handle.write(data)
    return {"digest": digest, "size": len(data)}


def layer_with_binary(output=VERSION_OUTPUT):
    script = f"#!/bin/sh\necho '{output}'\n".encode()
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w") as archive:
        member = tarfile.TarInfo("usr/local/bin/relay-api")
        member.size = len(script)
        member.mode = 0o755
        archive.addfile(member, io.BytesIO(script))
    raw = buffer.getvalue()
    return gzip.compress(raw, mtime=0), "sha256:" + hashlib.sha256(raw).hexdigest()


def build_layout(root, *, subject=True, subject_digest=None, layer_media_type="application/vnd.oci.image.layer.v1.tar+gzip", layer_data=None, builder_id="https://github.com/moby/buildkit", platform=("linux", "amd64"), provenance_commit=COMMIT, provenance_source="https://github.com/theakinwande/relay.git", provenance_args=None):
    compressed, diff_id = layer_with_binary()
    if layer_data is None:
        layer_data = compressed
    layer = write_blob(root, layer_data)
    config = {
        "architecture": platform[1],
        "os": platform[0],
        "rootfs": {"type": "layers", "diff_ids": [diff_id]},
        "config": {"Entrypoint": ["/usr/local/bin/relay-api"]},
        "created": "2026-12-22T00:00:00Z",
    }
    cfg = write_blob(root, json.dumps(config).encode())
    image_manifest = {
        "schemaVersion": 2,
        "mediaType": "application/vnd.oci.image.manifest.v1+json",
        "config": {"mediaType": "application/vnd.oci.image.config.v1+json", **cfg},
        "layers": [{"mediaType": layer_media_type, **layer}],
    }
    image = write_blob(root, json.dumps(image_manifest).encode())

    subject_digest = subject_digest or image["digest"].split(":", 1)[1]
    subject_list = (
        [{"name": "relay-api:" + VERSION, "digest": {"sha256": subject_digest}}]
        if subject
        else []
    )
    sbom_raw = (
        b'{\n  "subject": '
        + json.dumps(subject_list).encode()
        + b',\n  "predicateType": "https://spdx.dev/Document",\n  "predicate": {"spdxVersion": "SPDX-2.3", "name": "sbom"}\n}\n'
    )
    build_date = datetime.datetime.fromisoformat(BUILD_DATE.replace("Z", "+00:00"))
    request_args = {
        "build-arg:VERSION": VERSION,
        "build-arg:COMMIT": COMMIT,
        "build-arg:BUILD_DATE": BUILD_DATE,
        "build-arg:SOURCE_DATE_EPOCH": str(int(build_date.timestamp())),
        "target": "api",
    }
    if provenance_args:
        request_args.update(provenance_args)
    provenance_raw = json.dumps(
        {
            "_type": "https://in-toto.io/Statement/v1",
            "subject": subject_list,
            "predicateType": "https://slsa.dev/provenance/v1",
            "predicate": {
                "buildDefinition": {
                    "buildType": "https://example.invalid/build",
                    "externalParameters": {"request": {"args": request_args}},
                },
                "runDetails": {
                    "builder": {"id": builder_id},
                    "metadata": {
                        "buildkit_metadata": {
                            "vcs": {
                                "revision": provenance_commit,
                                "source": provenance_source,
                            }
                        }
                    },
                },
            },
        },
        indent=1,
    ).encode()
    sbom = write_blob(root, sbom_raw)
    provenance = write_blob(root, provenance_raw)
    att_config = write_blob(root, b'{"architecture":"unknown","os":"unknown"}')
    attestation_manifest = {
        "schemaVersion": 2,
        "mediaType": "application/vnd.oci.image.manifest.v1+json",
        "config": {"mediaType": "application/vnd.oci.image.config.v1+json", **att_config},
        "layers": [
            {"mediaType": "application/vnd.in-toto+json", **sbom},
            {"mediaType": "application/vnd.in-toto+json", **provenance},
        ],
    }
    attestation = write_blob(root, json.dumps(attestation_manifest).encode())
    inner_index = {
        "schemaVersion": 2,
        "mediaType": "application/vnd.oci.image.index.v1+json",
        "manifests": [
            {
                "mediaType": "application/vnd.oci.image.manifest.v1+json",
                "platform": {"architecture": platform[1], "os": platform[0]},
                **image,
            },
            {
                "mediaType": "application/vnd.oci.image.manifest.v1+json",
                **attestation,
                "annotations": {
                    "vnd.docker.reference.type": "attestation-manifest",
                    "vnd.docker.reference.digest": image["digest"],
                },
            },
        ],
    }
    inner = write_blob(root, json.dumps(inner_index).encode())
    outer_index = {
        "schemaVersion": 2,
        "mediaType": "application/vnd.oci.image.index.v1+json",
        "manifests": [{"mediaType": "application/vnd.oci.image.index.v1+json", **inner}],
    }
    with open(os.path.join(root, "index.json"), "w", encoding="utf-8") as handle:
        json.dump(outer_index, handle)
    return {
        "image": image,
        "sbom_raw": sbom_raw,
        "provenance_raw": provenance_raw,
        "sbom_digest": sbom["digest"],
        "provenance_digest": provenance["digest"],
    }


class VerifierTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = self.tmp.name
        self.oci = os.path.join(self.root, "oci")
        os.makedirs(self.oci)
        self.out = os.path.join(self.root, "out")
        os.makedirs(self.out)

    def tearDown(self):
        self.tmp.cleanup()

    def args(self):
        return [
            "--oci-dir", self.oci,
            "--target", "api",
            "--version", VERSION,
            "--commit", COMMIT,
            "--build-date", BUILD_DATE,
            "--platform", "linux/amd64",
            "--metadata-out", os.path.join(self.out, "metadata.json"),
            "--sbom-out", os.path.join(self.out, "sbom.json"),
            "--provenance-out", os.path.join(self.out, "provenance.json"),
        ]

    def run_main(self):
        stderr = io.StringIO()
        with contextlib.redirect_stderr(stderr):
            code = VERIFY.main(self.args())
        return code, stderr.getvalue()

    def outputs_exist(self):
        return [name for name in ("metadata.json", "sbom.json", "provenance.json") if os.path.exists(os.path.join(self.out, name))]

    def test_success_exports_original_attestation_bytes(self):
        fixture = build_layout(self.oci)
        code, stderr = self.run_main()
        self.assertEqual(code, 0, stderr)
        with open(os.path.join(self.out, "sbom.json"), "rb") as handle:
            self.assertEqual(handle.read(), fixture["sbom_raw"])
        with open(os.path.join(self.out, "provenance.json"), "rb") as handle:
            self.assertEqual(handle.read(), fixture["provenance_raw"])
        with open(os.path.join(self.out, "metadata.json"), encoding="utf-8") as handle:
            metadata = json.load(handle)
        records = {r["kind"]: r for r in metadata["attestations"]}
        self.assertEqual(records["sbom"]["statement_digest"], fixture["sbom_digest"])
        self.assertEqual(records["provenance"]["statement_digest"], fixture["provenance_digest"])
        self.assertEqual(metadata["image_manifest_digest"], fixture["image"]["digest"])
        self.assertTrue(metadata["binary_version_output"].startswith("relay-api version"))

    def test_missing_subject_is_rejected(self):
        build_layout(self.oci, subject=False)
        code, stderr = self.run_main()
        self.assertEqual(code, 1)
        self.assertIn("bind_oci_attestations", stderr)
        self.assertEqual(self.outputs_exist(), [])

    def test_builder_id_is_required(self):
        build_layout(self.oci, builder_id="")
        code, stderr = self.run_main()
        self.assertEqual(code, 1)
        self.assertIn("builder.id", stderr)
        self.assertNotIn("Traceback", stderr)

    def test_unsupported_layer_compression(self):
        build_layout(self.oci, layer_media_type="application/vnd.oci.image.layer.v1.tar+zstd")
        code, stderr = self.run_main()
        self.assertEqual(code, 1)
        self.assertIn("unsupported OCI layer compression", stderr)
        self.assertNotIn("Traceback", stderr)

    def test_corrupt_gzip_layer(self):
        build_layout(self.oci, layer_data=b"this is not gzip")
        code, stderr = self.run_main()
        self.assertEqual(code, 1)
        self.assertIn("not a readable tar archive", stderr)
        self.assertNotIn("Traceback", stderr)

    def test_blob_size_limit(self):
        descriptor = write_blob(self.oci, b"0123456789")
        with self.assertRaises(VERIFY.VerificationError):
            VERIFY.read_blob(self.oci, descriptor["digest"], max_bytes=5)

    def test_malformed_digest_cannot_escape_blob_directory(self):
        with self.assertRaises(VERIFY.VerificationError):
            VERIFY.read_blob(self.oci, "sha256:../../etc/passwd")

    def test_platform_mismatch(self):
        build_layout(self.oci, platform=("linux", "arm64"))
        code, stderr = self.run_main()
        self.assertEqual(code, 1)
        self.assertIn("expected linux/amd64", stderr)

    def test_mismatched_attestation_subject_is_rejected(self):
        build_layout(self.oci, subject_digest="0" * 64)
        code, stderr = self.run_main()
        self.assertEqual(code, 1)
        self.assertIn("subject does not reference image manifest", stderr)

    def test_wrong_provenance_source_repository_is_rejected(self):
        build_layout(self.oci, provenance_source="https://github.com/evil/fork.git")
        code, stderr = self.run_main()
        self.assertEqual(code, 1)
        self.assertIn("provenance VCS source", stderr)

    def test_wrong_provenance_revision_is_rejected(self):
        build_layout(self.oci, provenance_commit="deadbeef" * 5)
        code, stderr = self.run_main()
        self.assertEqual(code, 1)
        self.assertIn("provenance VCS revision", stderr)

    def test_wrong_provenance_build_argument_is_rejected(self):
        build_layout(self.oci, provenance_args={"build-arg:VERSION": "9.9.9"})
        code, stderr = self.run_main()
        self.assertEqual(code, 1)
        self.assertIn("provenance build argument", stderr)

    def test_source_repository_git_suffix_is_normalized(self):
        build_layout(self.oci)
        args = self.args()
        args += ["--source-repository", "https://github.com/theakinwande/relay"]
        code = VERIFY.main(args)
        self.assertEqual(code, 0)

    def test_output_paths_must_be_distinct(self):
        build_layout(self.oci)
        args = self.args()
        args[args.index("--provenance-out") + 1] = args[args.index("--sbom-out") + 1]
        stderr = io.StringIO()
        with contextlib.redirect_stderr(stderr):
            code = VERIFY.main(args)
        self.assertEqual(code, 1)
        self.assertIn("must be distinct", stderr.getvalue())


if __name__ == "__main__":
    unittest.main()
