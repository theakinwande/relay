# SPDX-License-Identifier: Apache-2.0
import contextlib
import datetime
import gzip
import hashlib
import importlib.util
import io
import json
import os
import shutil
import tarfile
import tempfile
import unittest
from unittest import mock

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))


def load_json(path, encoding="utf-8"):
    with open(path, encoding=encoding) as handle:
        return json.load(handle)


def dump_json(path, value):
    with open(path, "w", encoding="utf-8") as handle:
        json.dump(value, handle)


def load_script(name):
    path = os.path.join(SCRIPT_DIR, f"{name}.py")
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


VERIFY = load_script("verify_oci_release")
SIGN = load_script("sign_release_artifacts")
CONSUMER = load_script("verify_signed_release")

VERSION = "0.1.0-rc.1"
TAG = f"v{VERSION}"
COMMIT = "a" * 40
BUILD_DATE = "2026-12-22T00:00:00Z"
REPOSITORY = "theakinwande/relay"
SOURCE_REPOSITORY = f"https://github.com/{REPOSITORY}"
IDENTITY = (
    f"https://github.com/{REPOSITORY}/.github/workflows/release.yml"
    f"@refs/tags/{TAG}"
)
ISSUER = "https://token.actions.githubusercontent.com"
BUILDER_ID = "https://github.com/moby/buildkit"
IMAGE_NAMES = {
    "api": "relay-api",
    "worker": "relay-worker",
    "scheduler": "relay-scheduler",
    "backup": "relay-backup",
}

FAKE_COSIGN = r'''#!/usr/bin/env python3
import hashlib
import json
import os
import sys

IDENTITY = "@IDENTITY@"
ISSUER = "@ISSUER@"


def value(args, flag):
    try:
        return args[args.index(flag) + 1]
    except (ValueError, IndexError):
        return None


args = sys.argv[1:]
log_path = os.environ.get("STUB_COSIGN_LOG")
if log_path:
    with open(log_path, "a", encoding="utf-8") as handle:
        handle.write(json.dumps(args) + "\n")

if args == ["version"]:
    print("GitVersion: " + os.environ.get("STUB_COSIGN_VERSION", "v3.1.7"))
    print("GitCommit: stub")
    sys.exit(0)
if not args:
    sys.exit(2)

command = args[0]
bundle = value(args, "--bundle")
artifact = args[-1] if args else ""

if command == "sign-blob":
    if (
        "--yes" not in args
        or value(args, "--oidc-provider") != "github-actions"
        or value(args, "--oidc-client-id") != "sigstore"
        or not bundle
    ):
        print("unexpected sign-blob arguments", file=sys.stderr)
        sys.exit(2)
    if os.path.exists(bundle):
        print("refusing to overwrite bundle", file=sys.stderr)
        sys.exit(1)
    if os.environ.get("STUB_SIGN_FAIL_ON") == os.path.basename(artifact):
        with open(bundle, "w", encoding="utf-8") as handle:
            handle.write("partial")
        print("stub sign failure", file=sys.stderr)
        sys.exit(1)
    with open(artifact, "rb") as handle:
        digest = hashlib.sha256(handle.read()).hexdigest()
    payload = {
        "mediaType": "application/vnd.dev.sigstore.bundle.v0.3+json",
        "messageSignature": {"signature": "stub"},
        "verificationMaterial": {"certificate": {"rawBytes": "stub"}},
        "artifactSha256": digest,
    }
    with open(bundle, "x", encoding="utf-8") as handle:
        json.dump(payload, handle)
    sys.exit(0)

if command == "verify-blob":
    if (
        value(args, "--certificate-identity") != IDENTITY
        or value(args, "--certificate-oidc-issuer") != ISSUER
    ):
        print("identity or issuer mismatch", file=sys.stderr)
        sys.exit(1)
    if "--key" in args or any(a.startswith("--certificate-identity-regexp") for a in args):
        print("permissive verification rejected", file=sys.stderr)
        sys.exit(2)
    if (
        os.environ.get("STUB_COSIGN_FAIL_MODE") == "verify"
        or os.environ.get("STUB_VERIFY_FAIL_ON") == os.path.basename(artifact)
    ):
        print("stub verification failure", file=sys.stderr)
        sys.exit(1)
    try:
        with open(bundle, "r", encoding="utf-8") as handle:
            payload = json.load(handle)
        with open(artifact, "rb") as handle:
            digest = hashlib.sha256(handle.read()).hexdigest()
    except Exception as err:
        print(str(err), file=sys.stderr)
        sys.exit(1)
    if payload.get("artifactSha256") != digest:
        print("artifact digest mismatch", file=sys.stderr)
        sys.exit(1)
    sys.exit(0)

print("unknown command", file=sys.stderr)
sys.exit(2)
'''


def blob_path(root, digest):
    return os.path.join(root, "blobs", "sha256", digest.split(":", 1)[1])


def write_blob(root, data):
    digest = "sha256:" + hashlib.sha256(data).hexdigest()
    path = blob_path(root, digest)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as handle:
        handle.write(data)
    return {"digest": digest, "size": len(data)}


def build_layout(
    root,
    *,
    target="api",
    subject=True,
    subject_digest=None,
    include_attestation=True,
    include_sbom=True,
    include_provenance=True,
    builder_id=BUILDER_ID,
    provenance_commit=COMMIT,
    provenance_source=SOURCE_REPOSITORY + ".git",
    provenance_args=None,
):
    binary_name = IMAGE_NAMES[target]
    version_line = (
        f"{binary_name} version {VERSION} (commit {COMMIT}, built {BUILD_DATE})"
    )
    script = f"#!/bin/sh\necho '{version_line}'\n".encode()
    layer_buffer = io.BytesIO()
    with tarfile.open(fileobj=layer_buffer, mode="w") as archive:
        member = tarfile.TarInfo(f"usr/local/bin/{binary_name}")
        member.size = len(script)
        member.mode = 0o755
        archive.addfile(member, io.BytesIO(script))
    layer_tar = layer_buffer.getvalue()
    layer_tar_digest = "sha256:" + hashlib.sha256(layer_tar).hexdigest()
    layer_gzip = gzip.compress(layer_tar, mtime=0)
    layer = write_blob(root, layer_gzip)
    config = {
        "architecture": "amd64",
        "os": "linux",
        "rootfs": {"type": "layers", "diff_ids": [layer_tar_digest]},
        "config": {"Entrypoint": [f"/usr/local/bin/{binary_name}"]},
        "created": "2026-12-22T00:00:00Z",
    }
    cfg = write_blob(root, json.dumps(config).encode())
    image_manifest = {
        "schemaVersion": 2,
        "mediaType": "application/vnd.oci.image.manifest.v1+json",
        "config": {"mediaType": "application/vnd.oci.image.config.v1+json", **cfg},
        "layers": [
            {
                "mediaType": "application/vnd.oci.image.layer.v1.tar+gzip",
                **layer,
            }
        ],
    }
    image = write_blob(root, json.dumps(image_manifest).encode())
    subject_digest = subject_digest or image["digest"].split(":", 1)[1]
    subject_list = (
        [
            {
                "name": f"{binary_name}:{VERSION}",
                "digest": {"sha256": subject_digest},
            }
        ]
        if subject
        else []
    )
    sbom_raw = (
        b'{\n  "subject": '
        + json.dumps(subject_list).encode()
        + b',\n  "predicateType": "https://spdx.dev/Document",\n'
        b'  "predicate": {"spdxVersion": "SPDX-2.3", "name": "sbom"}\n}\n'
    )
    build_date = datetime.datetime.fromisoformat(
        BUILD_DATE.replace("Z", "+00:00")
    )
    request_args = {
        "build-arg:VERSION": VERSION,
        "build-arg:COMMIT": COMMIT,
        "build-arg:BUILD_DATE": BUILD_DATE,
        "build-arg:SOURCE_DATE_EPOCH": str(int(build_date.timestamp())),
        "target": target,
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
    attestation_layers = []
    if include_sbom:
        attestation_layers.append(
            {"mediaType": "application/vnd.in-toto+json", **write_blob(root, sbom_raw)}
        )
    if include_provenance:
        attestation_layers.append(
            {
                "mediaType": "application/vnd.in-toto+json",
                **write_blob(root, provenance_raw),
            }
        )
    manifests = [
        {
            "mediaType": "application/vnd.oci.image.manifest.v1+json",
            "platform": {"architecture": "amd64", "os": "linux"},
            **image,
        }
    ]
    if include_attestation and attestation_layers:
        att_config = write_blob(root, b'{"architecture":"unknown","os":"unknown"}')
        attestation_manifest = {
            "schemaVersion": 2,
            "mediaType": "application/vnd.oci.image.manifest.v1+json",
            "config": {
                "mediaType": "application/vnd.oci.image.config.v1+json",
                **att_config,
            },
            "layers": attestation_layers,
        }
        attestation = write_blob(root, json.dumps(attestation_manifest).encode())
        manifests.append(
            {
                "mediaType": "application/vnd.oci.image.manifest.v1+json",
                **attestation,
                "annotations": {
                    "vnd.docker.reference.type": "attestation-manifest",
                    "vnd.docker.reference.digest": image["digest"],
                },
            }
        )
    inner_index = {
        "schemaVersion": 2,
        "mediaType": "application/vnd.oci.image.index.v1+json",
        "manifests": manifests,
    }
    inner = write_blob(root, json.dumps(inner_index).encode())
    outer_index = {
        "schemaVersion": 2,
        "mediaType": "application/vnd.oci.image.index.v1+json",
        "manifests": [
            {"mediaType": "application/vnd.oci.image.index.v1+json", **inner}
        ],
    }
    with open(os.path.join(root, "index.json"), "w", encoding="utf-8") as handle:
        json.dump(outer_index, handle)
    with open(os.path.join(root, "oci-layout"), "w", encoding="utf-8") as handle:
        json.dump({"imageLayoutVersion": "1.0.0"}, handle)
    return {
        "image": image,
        "sbom_raw": sbom_raw,
        "provenance_raw": provenance_raw,
    }


def create_tar(layout_dir, tar_path):
    with tarfile.open(tar_path, "w") as archive:
        for dirpath, dirnames, filenames in os.walk(layout_dir):
            dirnames.sort()
            filenames.sort()
            for name in filenames:
                full = os.path.join(dirpath, name)
                rel = os.path.relpath(full, layout_dir).replace(os.sep, "/")
                info = archive.gettarinfo(full, arcname=rel)
                info.mtime = 0
                info.uid = info.gid = 0
                info.uname = info.gname = ""
                with open(full, "rb") as handle:
                    archive.addfile(info, handle)


def rewrite_checksums(release_dir, target):
    names = sorted(
        name
        for name in os.listdir(release_dir)
        if name != "checksums.txt"
        and os.path.isfile(os.path.join(release_dir, name))
        and not os.path.islink(os.path.join(release_dir, name))
    )
    lines = []
    for name in names:
        digest = CONSUMER.sha256_file(os.path.join(release_dir, name))
        lines.append(f"{digest}  {name}\n")
    with open(os.path.join(release_dir, "checksums.txt"), "w", encoding="utf-8") as h:
        h.writelines(lines)


def signer_environment(**overrides):
    env = {
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "GITHUB_ACTIONS": "true",
        "GITHUB_REPOSITORY": REPOSITORY,
        "GITHUB_SHA": COMMIT,
        "GITHUB_REF": f"refs/tags/{TAG}",
        "GITHUB_REF_TYPE": "tag",
        "GITHUB_REF_NAME": TAG,
        "GITHUB_WORKFLOW_REF": (
            f"{REPOSITORY}/.github/workflows/release.yml@refs/tags/{TAG}"
        ),
        "GITHUB_SERVER_URL": "https://github.com",
        "ACTIONS_ID_TOKEN_REQUEST_URL": "https://example.invalid/oidc?x=1",
        "ACTIONS_ID_TOKEN_REQUEST_TOKEN": "stub-token",
    }
    env.update(overrides)
    return env


class ReleaseSigningTestBase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = self.tmp.name
        self.cosign = os.path.join(self.root, "cosign-stub")
        script = (
            FAKE_COSIGN.replace("@IDENTITY@", IDENTITY).replace(
                "@ISSUER@", ISSUER
            )
        )
        with open(self.cosign, "w", encoding="utf-8") as handle:
            handle.write(script)
        os.chmod(self.cosign, 0o755)

    def tearDown(self):
        self.tmp.cleanup()

    def prepare_verified_dist(self, target="api", layout_options=None):
        layout = os.path.join(self.root, "oci")
        os.makedirs(layout)
        build_layout(layout, target=target, **(layout_options or {}))
        dist = os.path.join(self.root, "dist")
        os.makedirs(dist)
        stderr = io.StringIO()
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(
            stderr
        ):
            code = VERIFY.main(
                [
                    "--oci-dir",
                    layout,
                    "--target",
                    target,
                    "--version",
                    VERSION,
                    "--commit",
                    COMMIT,
                    "--build-date",
                    BUILD_DATE,
                    "--platform",
                    "linux/amd64",
                    "--source-repository",
                    SOURCE_REPOSITORY,
                    "--metadata-out",
                    os.path.join(dist, f"{target}.metadata.json"),
                    "--sbom-out",
                    os.path.join(dist, f"{target}.sbom.spdx.json"),
                    "--provenance-out",
                    os.path.join(dist, f"{target}.provenance.json"),
                ]
            )
        self.assertEqual(code, 0, stderr.getvalue())
        metadata = load_json(os.path.join(dist, f"{target}.metadata.json"))
        binding = {
            "image_name": f"{IMAGE_NAMES[target]}:{VERSION}",
            "builder_id": BUILDER_ID,
            "image_manifest_digest": metadata["image_manifest_digest"],
            "attestations": [
                {
                    "image_manifest_digest": metadata["image_manifest_digest"],
                    "statements": [
                        {"new_statement_digest": record["statement_digest"]}
                        for record in metadata["attestations"]
                    ],
                }
            ],
        }
        with open(
            os.path.join(dist, f"{target}.binding.json"), "w", encoding="utf-8"
        ) as handle:
            json.dump(binding, handle)
        create_tar(layout, os.path.join(dist, f"{target}.oci.tar"))
        return dist, layout, metadata

    def signer_args(self, dist, layout, target="api"):
        return [
            "--dist-dir",
            dist,
            "--oci-dir",
            layout,
            "--target",
            target,
            "--version",
            VERSION,
            "--commit",
            COMMIT,
            "--tag",
            TAG,
            "--build-date",
            BUILD_DATE,
            "--repository",
            REPOSITORY,
            "--cosign",
            self.cosign,
        ]

    def run_signer(self, dist, layout, env=None, extra_args=None):
        argv = self.signer_args(dist, layout) + (extra_args or [])
        stdout = io.StringIO()
        stderr = io.StringIO()
        with mock.patch.dict(
            os.environ,
            env if env is not None else signer_environment(),
            clear=True,
        ), contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
            code = SIGN.main(argv)
        return code, stdout.getvalue(), stderr.getvalue()

    def make_signed_release(self, target="api"):
        dist, layout, metadata = self.prepare_verified_dist(target)
        code, _, stderr = self.run_signer(dist, layout, signer_environment())
        self.assertEqual(code, 0, stderr)
        release = os.path.join(self.root, "release")
        os.makedirs(release)
        for name in os.listdir(dist):
            if name.startswith("."):
                continue
            full = os.path.join(dist, name)
            if os.path.isfile(full):
                shutil.copy2(full, os.path.join(release, name))
        with open(
            os.path.join(release, f"trivy-{target}.txt"), "w", encoding="utf-8"
        ) as handle:
            handle.write("stub trivy report\n")
        rewrite_checksums(release, target)
        return release, metadata

    def consumer_args(self, release, target="api", **overrides):
        values = {
            "release-dir": release,
            "target": target,
            "version": VERSION,
            "commit": COMMIT,
            "build-date": BUILD_DATE,
            "repository": REPOSITORY,
            "cosign": self.cosign,
        }
        values.update(overrides)
        argv = []
        for key, value in values.items():
            argv += [f"--{key}", value]
        return argv

    def run_consumer(self, release, target="api", env=None, **overrides):
        stdout = io.StringIO()
        stderr = io.StringIO()
        patch = (
            mock.patch.dict(os.environ, env, clear=True)
            if env is not None
            else contextlib.nullcontext()
        )
        with patch, contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(
            stderr
        ):
            code = CONSUMER.main(
                self.consumer_args(release, target, **overrides)
            )
        return code, stdout.getvalue(), stderr.getvalue()

    def replace_tar_with_layout(self, release, target="api", **layout_options):
        layout = os.path.join(self.root, "replacement-layout")
        if os.path.exists(layout):
            shutil.rmtree(layout)
        os.makedirs(layout)
        build_layout(layout, target=target, **layout_options)
        create_tar(layout, os.path.join(release, f"{target}.oci.tar"))
        rewrite_checksums(release, target)


class SignerTests(ReleaseSigningTestBase):
    def test_refuses_outside_github_actions(self):
        dist, layout, _ = self.prepare_verified_dist()
        code, _, stderr = self.run_signer(dist, layout, env={})
        self.assertEqual(code, 1)
        self.assertIn("refusing to sign outside GitHub Actions", stderr)
        self.assertFalse(
            os.path.exists(os.path.join(dist, "api.oci.tar.sigstore.json"))
        )

    def test_rejects_environment_mismatches(self):
        cases = [
            ("GITHUB_REPOSITORY", "evil/relay", "GITHUB_REPOSITORY"),
            ("GITHUB_SHA", "b" * 40, "GITHUB_SHA"),
            ("GITHUB_REF", "refs/heads/main", "GITHUB_REF"),
            ("GITHUB_REF_TYPE", "branch", "GITHUB_REF_TYPE"),
            ("GITHUB_REF_NAME", "main", "GITHUB_REF_NAME"),
            ("GITHUB_WORKFLOW_REF", f"{REPOSITORY}/.github/workflows/release.yml@refs/heads/main", "GITHUB_WORKFLOW_REF"),
            ("ACTIONS_ID_TOKEN_REQUEST_URL", "", "ACTIONS_ID_TOKEN_REQUEST_URL"),
            ("ACTIONS_ID_TOKEN_REQUEST_TOKEN", "", "ACTIONS_ID_TOKEN_REQUEST_TOKEN"),
        ]
        for key, value, expected in cases:
            with self.subTest(key=key):
                if os.path.exists(os.path.join(self.root, "dist")):
                    shutil.rmtree(os.path.join(self.root, "dist"))
                if os.path.exists(os.path.join(self.root, "oci")):
                    shutil.rmtree(os.path.join(self.root, "oci"))
                dist, layout, _ = self.prepare_verified_dist()
                code, _, stderr = self.run_signer(
                    dist, layout, signer_environment(**{key: value})
                )
                self.assertEqual(code, 1)
                self.assertIn(expected, stderr)

    def test_rejects_non_github_issuer(self):
        dist, layout, _ = self.prepare_verified_dist()
        code, _, stderr = self.run_signer(
            dist,
            layout,
            extra_args=["--issuer", "https://evil.example"],
        )
        self.assertEqual(code, 1)
        self.assertIn("requires OIDC issuer", stderr)

    def test_rejects_wrong_cosign_version(self):
        dist, layout, _ = self.prepare_verified_dist()
        code, _, stderr = self.run_signer(
            dist,
            layout,
            env=signer_environment(STUB_COSIGN_VERSION="v3.1.6"),
        )
        self.assertEqual(code, 1)
        self.assertIn("expected pinned v3.1.7", stderr)

    def test_signs_exact_artifacts_and_records_report(self):
        dist, layout, _ = self.prepare_verified_dist()
        log = os.path.join(self.root, "cosign.log")
        env = signer_environment(STUB_COSIGN_LOG=log)
        code, stdout, stderr = self.run_signer(dist, layout, env=env)
        self.assertEqual(code, 0, stderr)
        report = load_json(os.path.join(dist, "api.signatures.json"))
        self.assertEqual(report["schema"], "relay-signing-report-v1")
        self.assertEqual(report["certificate_identity"], IDENTITY)
        self.assertEqual(report["oidc_issuer"], ISSUER)
        self.assertEqual(report["repository"], REPOSITORY)
        self.assertEqual(report["source_repository"], SOURCE_REPOSITORY)
        self.assertEqual(report["commit"], COMMIT)
        self.assertEqual(report["tag"], TAG)
        self.assertEqual(report["cosign_version"], "v3.1.7")
        self.assertEqual(
            set(report["artifacts"]), {"oci", "sbom", "provenance"}
        )
        with open(log, encoding="utf-8") as handle:
            invocations = [
                json.loads(line) for line in handle.read().splitlines()
            ]
        sign_calls = [a for a in invocations if a and a[0] == "sign-blob"]
        verify_calls = [a for a in invocations if a and a[0] == "verify-blob"]
        self.assertEqual(len(sign_calls), 3)
        self.assertEqual(len(verify_calls), 3)
        for call in sign_calls:
            self.assertIn("--yes", call)
            self.assertNotIn("--key", call)
            self.assertNotIn("--identity-token", call)
            self.assertEqual(call[call.index("--oidc-provider") + 1], "github-actions")
            self.assertEqual(call[call.index("--oidc-client-id") + 1], "sigstore")
        for call in verify_calls:
            self.assertEqual(call[call.index("--certificate-identity") + 1], IDENTITY)
            self.assertEqual(
                call[call.index("--certificate-oidc-issuer") + 1], ISSUER
            )
            self.assertNotIn("--key", call)

    def test_cleans_partial_bundles_when_signing_fails(self):
        dist, layout, _ = self.prepare_verified_dist()
        code, _, stderr = self.run_signer(
            dist,
            layout,
            env=signer_environment(STUB_SIGN_FAIL_ON="api.sbom.spdx.json"),
        )
        self.assertEqual(code, 1)
        self.assertIn("cosign sign-blob failed", stderr)
        self.assertEqual(
            [name for name in os.listdir(dist) if name.endswith(".sigstore.json")],
            [],
        )
        self.assertFalse(os.path.exists(os.path.join(dist, "api.signatures.json")))

    def test_cleans_bundles_when_post_sign_verify_fails(self):
        dist, layout, _ = self.prepare_verified_dist()
        code, _, stderr = self.run_signer(
            dist,
            layout,
            env=signer_environment(STUB_VERIFY_FAIL_ON="api.provenance.json"),
        )
        self.assertEqual(code, 1)
        self.assertIn("signature verification failed", stderr)
        self.assertEqual(
            [name for name in os.listdir(dist) if name.endswith(".sigstore.json")],
            [],
        )

    def test_rejects_tampered_standalone_sbom(self):
        dist, layout, _ = self.prepare_verified_dist()
        path = os.path.join(dist, "api.sbom.spdx.json")
        with open(path, "ab") as handle:
            handle.write(b" ")
        code, _, stderr = self.run_signer(dist, layout)
        self.assertEqual(code, 1)
        self.assertIn("standalone SBOM", stderr)

    def test_rejects_tampered_release_tar(self):
        dist, layout, _ = self.prepare_verified_dist()
        path = os.path.join(dist, "api.oci.tar")
        payload = b"tampered"
        with tarfile.open(path, "a") as archive:
            member = tarfile.TarInfo("extra")
            member.size = len(payload)
            archive.addfile(member, io.BytesIO(payload))
        code, _, stderr = self.run_signer(dist, layout)
        self.assertEqual(code, 1)
        self.assertIn("release tar contents", stderr)

    def test_rejects_binding_record_with_other_image_digest(self):
        dist, layout, _ = self.prepare_verified_dist()
        path = os.path.join(dist, "api.binding.json")
        binding = load_json(path)
        binding["attestations"][0]["image_manifest_digest"] = "sha256:" + "0" * 64
        dump_json(path, binding)
        code, _, stderr = self.run_signer(dist, layout)
        self.assertEqual(code, 1)
        self.assertIn("references another image digest", stderr)

    def test_rejects_existing_signature_bundle(self):
        dist, layout, _ = self.prepare_verified_dist()
        with open(
            os.path.join(dist, "api.sbom.spdx.json.sigstore.json"), "w"
        ) as handle:
            handle.write("{}")
        code, _, stderr = self.run_signer(dist, layout)
        self.assertEqual(code, 1)
        self.assertIn("refusing to overwrite existing signature bundle", stderr)


class ConsumerVerifierTests(ReleaseSigningTestBase):
    def test_verifies_valid_signed_release(self):
        release, metadata = self.make_signed_release()
        code, stdout, stderr = self.run_consumer(release)
        self.assertEqual(code, 0, stderr)
        summary = json.loads(stdout)
        self.assertTrue(summary["verified"])
        self.assertEqual(summary["image_manifest_digest"], metadata["image_manifest_digest"])
        self.assertEqual(summary["certificate_identity"], IDENTITY)
        self.assertEqual(summary["cosign_version"], "v3.1.7")

    def test_rejects_modified_metadata_image_digest(self):
        release, _ = self.make_signed_release()
        path = os.path.join(release, "api.metadata.json")
        metadata = load_json(path)
        metadata["image_manifest_digest"] = "sha256:" + "0" * 64
        dump_json(path, metadata)
        rewrite_checksums(release, "api")
        code, _, stderr = self.run_consumer(release)
        self.assertEqual(code, 1)
        self.assertIn("metadata", stderr)

    def test_rejects_modified_oci_tar_blob(self):
        release, _ = self.make_signed_release()
        layout = os.path.join(self.root, "corrupt-layout")
        os.makedirs(layout)
        fixture = build_layout(layout)
        path = blob_path(layout, fixture["image"]["digest"])
        with open(path, "ab") as handle:
            handle.write(b"corrupt")
        create_tar(layout, os.path.join(release, "api.oci.tar"))
        rewrite_checksums(release, "api")
        code, _, stderr = self.run_consumer(release)
        self.assertEqual(code, 1)
        self.assertIn("blob content does not match its digest", stderr)

    def test_rejects_wrong_certificate_identity(self):
        release, _ = self.make_signed_release()
        path = os.path.join(release, "api.signatures.json")
        report = load_json(path)
        report["certificate_identity"] = (
            f"https://github.com/evil/relay/.github/workflows/release.yml"
            f"@refs/tags/{TAG}"
        )
        dump_json(path, report)
        rewrite_checksums(release, "api")
        code, _, stderr = self.run_consumer(release)
        self.assertEqual(code, 1)
        self.assertIn("certificate_identity", stderr)

    def test_rejects_wrong_oidc_issuer(self):
        release, _ = self.make_signed_release()
        path = os.path.join(release, "api.signatures.json")
        report = load_json(path)
        report["oidc_issuer"] = "https://evil.example"
        dump_json(path, report)
        rewrite_checksums(release, "api")
        code, _, stderr = self.run_consumer(release)
        self.assertEqual(code, 1)
        self.assertIn("oidc_issuer", stderr)

    def test_rejects_wrong_repository_in_report(self):
        release, _ = self.make_signed_release()
        path = os.path.join(release, "api.signatures.json")
        report = load_json(path)
        report["repository"] = "evil/relay"
        dump_json(path, report)
        rewrite_checksums(release, "api")
        code, _, stderr = self.run_consumer(release)
        self.assertEqual(code, 1)
        self.assertIn("repository", stderr)

    def test_rejects_wrong_workflow_identity(self):
        release, _ = self.make_signed_release()
        code, _, stderr = self.run_consumer(release, workflow="other.yml")
        self.assertEqual(code, 1)
        self.assertIn("certificate_identity", stderr)

    def test_rejects_wrong_commit_in_report(self):
        release, _ = self.make_signed_release()
        path = os.path.join(release, "api.signatures.json")
        report = load_json(path)
        report["commit"] = "b" * 40
        dump_json(path, report)
        rewrite_checksums(release, "api")
        code, _, stderr = self.run_consumer(release)
        self.assertEqual(code, 1)
        self.assertIn("commit", stderr)

    def test_rejects_wrong_expected_commit_against_provenance(self):
        release, _ = self.make_signed_release()
        code, _, stderr = self.run_consumer(release, commit="b" * 40)
        self.assertEqual(code, 1)
        self.assertIn("provenance", stderr)
        self.assertIn("COMMIT", stderr)

    def test_rejects_wrong_repository_against_provenance(self):
        release, _ = self.make_signed_release()
        code, _, stderr = self.run_consumer(release, repository="evil/relay")
        self.assertEqual(code, 1)
        self.assertIn("provenance VCS source", stderr)

    def test_rejects_non_github_issuer_argument(self):
        release, _ = self.make_signed_release()
        code, _, stderr = self.run_consumer(release, issuer="https://evil.example")
        self.assertEqual(code, 1)
        self.assertIn("requires OIDC issuer", stderr)

    def test_rejects_modified_sbom(self):
        release, _ = self.make_signed_release()
        path = os.path.join(release, "api.sbom.spdx.json")
        with open(path, "ab") as handle:
            handle.write(b" ")
        rewrite_checksums(release, "api")
        code, _, stderr = self.run_consumer(release)
        self.assertEqual(code, 1)
        self.assertIn("standalone SBOM", stderr)

    def test_rejects_modified_provenance(self):
        release, _ = self.make_signed_release()
        path = os.path.join(release, "api.provenance.json")
        with open(path, "ab") as handle:
            handle.write(b" ")
        rewrite_checksums(release, "api")
        code, _, stderr = self.run_consumer(release)
        self.assertEqual(code, 1)
        self.assertIn("standalone provenance", stderr)

    def test_rejects_missing_signature_bundle(self):
        release, _ = self.make_signed_release()
        os.unlink(os.path.join(release, "api.oci.tar.sigstore.json"))
        rewrite_checksums(release, "api")
        code, _, stderr = self.run_consumer(release)
        self.assertEqual(code, 1)
        self.assertIn("missing required files", stderr)

    def test_rejects_missing_provenance_attestation(self):
        release, _ = self.make_signed_release()
        self.replace_tar_with_layout(release, include_provenance=False)
        code, _, stderr = self.run_consumer(release)
        self.assertEqual(code, 1)
        self.assertIn("attestation", stderr)

    def test_rejects_mismatched_attestation_subject(self):
        release, _ = self.make_signed_release()
        self.replace_tar_with_layout(release, subject_digest="0" * 64)
        code, _, stderr = self.run_consumer(release)
        self.assertEqual(code, 1)
        self.assertIn("subject does not reference image manifest", stderr)

    def test_rejects_binding_builder_mismatch(self):
        release, _ = self.make_signed_release()
        path = os.path.join(release, "api.binding.json")
        binding = load_json(path)
        binding["builder_id"] = "https://evil.example/builder"
        dump_json(path, binding)
        rewrite_checksums(release, "api")
        code, _, stderr = self.run_consumer(release)
        self.assertEqual(code, 1)
        self.assertIn("builder_id", stderr)

    def test_rejects_wrong_cosign_version(self):
        release, _ = self.make_signed_release()
        code, _, stderr = self.run_consumer(
            release, env={"STUB_COSIGN_VERSION": "v3.1.6"}
        )
        self.assertEqual(code, 1)
        self.assertIn("expected pinned v3.1.7", stderr)

    def test_rejects_cosign_verification_failure(self):
        release, _ = self.make_signed_release()
        code, _, stderr = self.run_consumer(
            release, env={"STUB_COSIGN_FAIL_MODE": "verify"}
        )
        self.assertEqual(code, 1)
        self.assertIn("cosign verification failed", stderr)

    def test_rejects_modified_checksum(self):
        release, _ = self.make_signed_release()
        path = os.path.join(release, "checksums.txt")
        with open(path, encoding="utf-8") as handle:
            lines = handle.read().splitlines()
        lines[0] = "0" * 64 + lines[0][64:]
        with open(path, "w", encoding="utf-8") as handle:
            handle.write("\n".join(lines) + "\n")
        code, _, stderr = self.run_consumer(release)
        self.assertEqual(code, 1)
        self.assertIn("checksum manifest expects", stderr)

    def test_rejects_unexpected_release_file(self):
        release, _ = self.make_signed_release()
        with open(os.path.join(release, "extra.txt"), "w") as handle:
            handle.write("extra\n")
        rewrite_checksums(release, "api")
        code, _, stderr = self.run_consumer(release)
        self.assertEqual(code, 1)
        self.assertIn("unexpected file", stderr)

    def test_rejects_wrong_artifact_digest_in_report(self):
        release, _ = self.make_signed_release()
        path = os.path.join(release, "api.signatures.json")
        report = load_json(path)
        report["artifacts"]["sbom"]["sha256"] = "0" * 64
        dump_json(path, report)
        rewrite_checksums(release, "api")
        code, _, stderr = self.run_consumer(release)
        self.assertEqual(code, 1)
        self.assertIn("artifact SHA-256", stderr)


if __name__ == "__main__":
    unittest.main()
