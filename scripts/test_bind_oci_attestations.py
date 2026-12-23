# SPDX-License-Identifier: Apache-2.0
import contextlib
import hashlib
import importlib.util
import io
import json
import os
import tempfile
import unittest

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
spec = importlib.util.spec_from_file_location(
    "bind_oci_attestations", os.path.join(SCRIPT_DIR, "bind_oci_attestations.py")
)
BIND = importlib.util.module_from_spec(spec)
spec.loader.exec_module(BIND)

BUILDER_ID = "https://github.com/moby/buildkit"
IMAGE_NAME = "relay-api:0.1.0-rc.1"


def blob_path(root, digest):
    return os.path.join(root, "blobs", "sha256", digest.split(":", 1)[1])


def write_blob(root, data):
    digest = "sha256:" + hashlib.sha256(data).hexdigest()
    os.makedirs(os.path.dirname(blob_path(root, digest)), exist_ok=True)
    with open(blob_path(root, digest), "wb") as handle:
        handle.write(data)
    return {"digest": digest, "size": len(data)}


def read_json_blob(root, digest):
    with open(blob_path(root, digest), "rb") as handle:
        return json.load(handle)


def build_layout(root, *, reference_digest=None, existing_subject=None, with_attestation=True):
    config = write_blob(root, b'{"architecture":"amd64","os":"linux"}')
    image_manifest = write_blob(
        root,
        json.dumps(
            {
                "schemaVersion": 2,
                "mediaType": "application/vnd.oci.image.manifest.v1+json",
                "config": {"mediaType": "application/vnd.oci.image.config.v1+json", **config},
                "layers": [],
            }
        ).encode(),
    )
    image_digest = image_manifest["digest"]
    manifests = [
        {"mediaType": "application/vnd.oci.image.manifest.v1+json", **image_manifest}
    ]
    sbom_raw = prov_raw = None

    if with_attestation:
        subject = existing_subject if existing_subject is not None else []
        sbom_raw = json.dumps(
            {
                "subject": subject,
                "predicateType": "https://spdx.dev/Document",
                "predicate": {"spdxVersion": "SPDX-2.3", "name": "sbom"},
            }
        ).encode()
        prov_raw = json.dumps(
            {
                "subject": subject,
                "predicateType": "https://slsa.dev/provenance/v1",
                "predicate": {
                    "buildDefinition": {"buildType": "https://example.invalid/build"},
                    "runDetails": {"builder": {"id": ""}, "metadata": {"invocationId": "test"}},
                },
            }
        ).encode()
        sbom = write_blob(root, sbom_raw)
        provenance = write_blob(root, prov_raw)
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
        manifests.append(
            {
                "mediaType": "application/vnd.oci.image.manifest.v1+json",
                **attestation,
                "annotations": {
                    "vnd.docker.reference.type": "attestation-manifest",
                    "vnd.docker.reference.digest": reference_digest or image_digest,
                },
            }
        )

    inner = write_blob(
        root,
        json.dumps(
            {
                "schemaVersion": 2,
                "mediaType": "application/vnd.oci.image.index.v1+json",
                "manifests": manifests,
            }
        ).encode(),
    )
    with open(os.path.join(root, "index.json"), "w", encoding="utf-8") as handle:
        json.dump(
            {
                "schemaVersion": 2,
                "mediaType": "application/vnd.oci.image.index.v1+json",
                "manifests": [
                    {"mediaType": "application/vnd.oci.image.index.v1+json", **inner}
                ],
            },
            handle,
        )
    return {"image_digest": image_digest, "sbom_raw": sbom_raw, "provenance_raw": prov_raw}


class BinderTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = self.tmp.name
        self.oci = os.path.join(self.root, "oci")
        os.makedirs(self.oci)
        self.report = os.path.join(self.root, "binding.json")

    def tearDown(self):
        self.tmp.cleanup()

    def args(self):
        return [
            "--oci-dir", self.oci,
            "--image-name", IMAGE_NAME,
            "--builder-id", BUILDER_ID,
            "--report-out", self.report,
        ]

    def run_main(self):
        stderr = io.StringIO()
        with contextlib.redirect_stderr(stderr):
            code = BIND.main(self.args())
        return code, stderr.getvalue()

    def statements(self):
        with open(os.path.join(self.oci, "index.json"), encoding="utf-8") as handle:
            index = json.load(handle)
        inner = read_json_blob(self.oci, index["manifests"][0]["digest"])
        attestation = [m for m in inner["manifests"] if m.get("annotations", {}).get("vnd.docker.reference.type") == "attestation-manifest"][0]
        manifest = read_json_blob(self.oci, attestation["digest"])
        return [read_json_blob(self.oci, layer["digest"]) for layer in manifest["layers"]]

    def test_binds_image_subject_and_builder(self):
        fixture = build_layout(self.oci)
        code, stderr = self.run_main()
        self.assertEqual(code, 0, stderr)
        statements = self.statements()
        image_hex = fixture["image_digest"].split(":", 1)[1]
        for statement in statements:
            self.assertEqual(statement["subject"], [{"name": IMAGE_NAME, "digest": {"sha256": image_hex}}])
        provenance = [s for s in statements if s["predicateType"].startswith("https://slsa.dev/")][0]
        self.assertEqual(provenance["predicate"]["runDetails"]["builder"]["id"], BUILDER_ID)
        self.assertEqual(provenance["predicate"]["runDetails"]["metadata"]["invocationId"], "test")

    def test_binding_is_idempotent(self):
        build_layout(self.oci)
        self.assertEqual(self.run_main()[0], 0)
        with open(os.path.join(self.oci, "index.json"), "rb") as handle:
            first = handle.read()
        self.assertEqual(self.run_main()[0], 0)
        with open(os.path.join(self.oci, "index.json"), "rb") as handle:
            second = handle.read()
        self.assertEqual(first, second)

    def test_mismatched_reference_annotation_is_refused(self):
        other = write_blob(self.oci, b"other")
        build_layout(self.oci, reference_digest=other["digest"])
        with open(os.path.join(self.oci, "index.json"), "rb") as handle:
            before = handle.read()
        code, stderr = self.run_main()
        self.assertEqual(code, 1)
        self.assertIn("not bound to the release image", stderr)
        with open(os.path.join(self.oci, "index.json"), "rb") as handle:
            self.assertEqual(handle.read(), before)

    def test_existing_foreign_subject_is_refused(self):
        build_layout(self.oci, existing_subject=[{"name": "other", "digest": {"sha256": "0" * 64}}])
        code, stderr = self.run_main()
        self.assertEqual(code, 1)
        self.assertIn("does not reference the release image", stderr)

    def test_layout_without_attestation_is_refused(self):
        build_layout(self.oci, with_attestation=False)
        code, stderr = self.run_main()
        self.assertEqual(code, 1)
        self.assertIn("no attestation manifests", stderr)

    def test_only_subject_and_builder_change_semantically(self):
        fixture = build_layout(self.oci)
        before = json.loads(fixture["provenance_raw"])
        self.assertEqual(self.run_main()[0], 0)
        after = [s for s in self.statements() if s["predicateType"].startswith("https://slsa.dev/")][0]
        self.assertEqual(before["predicate"]["buildDefinition"], after["predicate"]["buildDefinition"])
        self.assertEqual(before["predicate"]["runDetails"]["metadata"], after["predicate"]["runDetails"]["metadata"])
        self.assertNotEqual(before["subject"], after["subject"])


if __name__ == "__main__":
    unittest.main()
