"""Publish the exact network-isolated Linux test subject. This key cannot authorize a host operation."""
import base64
import json
import os
from pathlib import Path
import re
import subprocess as sp
import tarfile
import tempfile
import urllib.request

if __package__:
    from .image import digest, encode, OCI
    from .isolation import isolated
    from .check_host import CASES
else:
    from image import digest, encode, OCI
    from isolation import isolated
    from check_host import CASES

DOMAIN = b"fugue.edge-host-publication/v1\n"
REPOSITORY = "platform/edge-host"
SOURCE = "haproxy-source.tar.gz"
HERE = Path(__file__).resolve().parent
KEY = Path("/var/lib/fugue-release-manager/keys/publication.pem")
PUBLIC = KEY.with_suffix(".der")


def unpack(path, target, arch):
    names = {"revision", "toolchain", "checksums", SOURCE, "event.test", "manager.test", "haproxy",
             "edge-host-linux-" + arch + ".tar.gz", "manifest.json", "package.sha256", "verified-manifest.sha256"}
    hashes = {}
    with tarfile.open(path, "r:") as tar:
        for entry in tar:
            if not entry.isfile() or entry.name not in names or entry.name in hashes or not 0 < entry.size <= 128 << 20:
                raise ValueError("unexpected host qualification input")
            data = tar.extractfile(entry).read()
            with (target / entry.name).open("xb") as f:
                f.write(data)
            hashes[entry.name] = digest(data)[7:]
    if set(hashes) != names:
        raise ValueError("missing qualification inputs")
    return hashes


def check_package(folder, plan, recipe):
    from scripts.edge_host_enrollment import package
    intent = plan["hostPublication"]
    revision = plan["headSha"]
    if (intent["arch"] != recipe["arch"] or
            sp.check_output(["git", "rev-parse", revision + ":tests/edge-event"], text=True).strip() != recipe["buildTree"]):
        raise ValueError("proxy recipe changed")
    manifest, archive, _ = package(folder, revision)
    if (manifest["arch"] != intent["arch"] or manifest["files"]["bin/haproxy"] != recipe["sha256"]
            or digest((folder / SOURCE).read_bytes())[7:] != recipe["sourceSHA256"]):
        raise ValueError("qualification and audited proxy differ")
    return [archive, folder / "manifest.json", folder / SOURCE]


def qualify(work, folder, plan, image):
    bundle = work / "qualification.tar"
    hashes = unpack(bundle, folder, plan["hostPublication"]["arch"])
    recipe = json.loads((HERE / "haproxy.json").read_bytes())
    assets = check_package(folder, plan, recipe)
    if hashes["haproxy"] != recipe["sha256"]:
        raise ValueError("qualification tested another proxy")
    with isolated("qualification", image, folder) as cmd:
        with bundle.open("rb") as f:
            sp.run([*cmd, "tar", "xf", "-"], stdin=f, check=True, timeout=160)
        report = sp.check_output([*cmd, "python3", "-B", "-"],
                                 input=(HERE / "check_host.py").read_bytes(), timeout=280)
    proof = json.loads(report)
    if (proof["hashes"] != hashes or not CASES.issubset(proof["events"])
            or "TestStageQualifiedArchive" not in proof["manager"]):
        raise ValueError("different qualification subjects or required tests missing")
    (folder / "qualification.json").write_bytes(report)
    return assets


def sign(statement):
    if (KEY.is_symlink() or KEY.stat().st_uid != os.getuid() or KEY.stat().st_mode & 0o077
            or sp.check_output(["openssl", "pkey", "-in", KEY, "-pubout", "-outform", "DER"]) != PUBLIC.read_bytes()):
        raise ValueError("untrusted package issuer")
    from scripts.edge_host_enrollment import sign_bytes
    raw = encode(statement)
    return encode(dict(statement=base64.b64encode(raw).decode(), signature=sign_bytes(DOMAIN + raw, KEY.read_bytes())))


def verify(envelope, revision, public):
    obj = json.loads(envelope)
    raw = base64.b64decode(obj["statement"], validate=True)
    signed = json.loads(raw)
    if (raw != encode(signed) or signed["revision"] != revision
            or signed["schema"] != "fugue.edge-host-publication/v1" or not re.fullmatch(r"[a-f0-9]{128}", obj["signature"])):
        raise ValueError("wrong publication subject")
    with tempfile.TemporaryDirectory() as name:
        root = Path(name)
        (root / "statement").write_bytes(DOMAIN + raw)
        (root / "signature").write_bytes(bytes.fromhex(obj["signature"]))
        sp.run(["openssl", "pkeyutl", "-verify", "-pubin", "-keyform", "DER", "-inkey", public,
                "-rawin", "-in", root / "statement", "-sigfile", root / "signature"],
               stdout=sp.DEVNULL, stderr=sp.PIPE, timeout=10, check=True)
    return signed


def store(origin, assets, envelope, revision):
    layers = []
    for f in assets:
        kind = "metadata.v1+json" if f.suffix == ".json" else "layer.v1.tar+gzip"
        layers.append(origin.upload(REPOSITORY, f.read_bytes(), kind))
    config = origin.upload(REPOSITORY, envelope, "config.v1+json")
    media = OCI + "manifest.v1+json"
    raw = encode(dict(schemaVersion=2, mediaType=media, config=config, layers=layers))
    origin.put_immutable(REPOSITORY, revision, raw, media)
    for desc in [config, *layers]:
        data = origin.request("GET", "/v2/" + REPOSITORY + "/blobs/" + desc["digest"], [200])[2]
        if len(data) != desc["size"] or digest(data) != desc["digest"]:
            raise ValueError("origin read-back did not match publication")
    return digest(raw)


def public_asset(origin, revision, name, expected, limit):
    if not re.fullmatch("[0-9a-f]{40}", revision) or not re.fullmatch("[a-z0-9.-]+", name):
        raise ValueError("invalid host file identity")
    url = origin.rstrip("/") + "/install/edge-host/" + revision + "/" + name
    if not url.startswith("https://"):
        raise ValueError("TLS required for public read-back")
    with urllib.request.urlopen(url, timeout=90) as response:
        if response.geturl() != url or response.status != 200:
            raise ValueError("wrong download origin")
        raw = response.read(limit + 1)
    if not 0 < len(raw) <= limit or digest(raw) != expected:
        raise ValueError("public bytes do not match publication")
    return raw


def publish(work, plan, image, intake, *, preview):
    rev = plan["headSha"]
    folder = work / "edge-host"
    folder.mkdir()
    assets = qualify(work, folder, plan, image)
    statement = dict(schema="fugue.edge-host-publication/v1", revision=rev, base=plan["baseSha"],
                     generation=plan["hostPublication"]["generation"], plan=plan["planDigest"],
                     builder=(work / "job-id").read_text().strip(),
                     verifier=json.loads((folder / "qualification-pod.json").read_bytes()),
                     qualification=digest((folder / "qualification.json").read_bytes()),
                     assets={f.name: dict(size=f.stat().st_size, digest=digest(f.read_bytes())) for f in assets})
    if preview:
        return
    declaration = sign(statement)
    if verify(declaration, rev, PUBLIC) != statement:
        raise ValueError("invalid publication signature")
    (folder / "publication.json").write_bytes(declaration)
    if sp.check_output(["git", "ls-remote", "origin", "refs/heads/main"], text=True).split() != [rev, "refs/heads/main"]:
        raise ValueError("superseded host package")
    with intake(folder) as origin:
        manifest = store(origin, assets, declaration, rev)
    url = json.loads(Path("deploy/environments/production/node-resource-policy/targets.json").read_bytes())["origin"]
    for asset in assets:
        public_asset(url, rev, asset.name, statement["assets"][asset.name]["digest"], asset.stat().st_size)
    receipt = dict(publication=digest(declaration), revision=rev, generation=statement["generation"],
                   manifest=digest(assets[1].read_bytes())[7:], archive=digest(assets[0].read_bytes())[7:],
                   oci=manifest)
    for name in ("event.test", "manager.test", "haproxy"):
        (folder / name).unlink()
    (work / "qualification.tar").unlink()
    return receipt
