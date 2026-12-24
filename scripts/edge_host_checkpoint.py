"""Keep a signed copy of the evidence a detached Edge still depends on.

The cluster stores bytes, never trust. An archived receipt still needs its
successful main run. A package still needs the declared digests, its original
source run and the public release. Neither record can stand in for a new
observation or a host instruction.
"""
import base64
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

from scripts import edge_host_enrollment as enrollment
from scripts import reconcile_front_probe_transport as transport
from scripts.edge_fleet import POLICY, require
from scripts.edge_fleet_host import STANDALONE, transition
from scripts.edge_gateway_pair import canonical
from scripts.edge_host_standalone import exit_declaration, verified_withdrawal

DOMAIN = b"fugue.edge-host-checkpoint/v1\n"
LIMIT = 256 << 10
PROOF = ("revision", "manifest.json", "verified-manifest.sha256", "package.sha256")
LABELS = {"app.kubernetes.io/managed-by": "fugue-edge-fleet",
          "app.kubernetes.io/component": "edge-host-checkpoint"}


def host_setting(name, default=None):
    deployment = enrollment.read("deploy/releases/api/deployment.json")
    values = [e["value"] for obj in deployment["items"] if obj["kind"] == "Deployment"
              for c in obj["spec"]["template"]["spec"]["containers"] for e in c.get("env", [])
              if e["name"] == name]
    require(len(values) == 1 or (not values and default is not None), "ambiguous host trust setting")
    return values[0] if values else default


def issuer():
    key = host_setting("FUGUE_EDGE_HOST_ISSUER_SPKI")
    spki = base64.b64decode(key, validate=True)
    require(len(spki) == 44, "missing declared Fleet issuer")
    return spki


def verify(envelope, repo, machine, public):
    require(envelope.keys() == {"record", "signature"} and len(canonical(envelope)) <= LIMIT,
            "unexpected host checkpoint")
    record = envelope["record"]
    require(record["repository"] == repo and record["machine"] == machine
            and re.fullmatch("[a-f0-9]{128}", envelope["signature"]), "different host checkpoint")
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        (root / "issuer").write_bytes(public)
        (root / "statement").write_bytes(DOMAIN + canonical(record))
        (root / "signature").write_bytes(bytes.fromhex(envelope["signature"]))
        verified = subprocess.run(["openssl", "pkeyutl", "-verify", "-pubin", "-keyform", "DER",
                                   "-inkey", str(root / "issuer"), "-rawin", "-in", str(root / "statement"),
                                   "-sigfile", str(root / "signature")], capture_output=True, timeout=15)
        require(verified.returncode == 0, "invalid host checkpoint signature")
    return record


def historical(envelope, repo, machine, public):
    # The one-time upgrade freezes the exact historical envelopes after
    # verification. A retired key cannot authorize a new receipt or command.
    archive = enrollment.ROOT / "keys" / "checkpoints"
    pin = archive / enrollment.digest(canonical(envelope))
    if pin.exists():
        require(not pin.is_symlink() and pin.stat().st_uid == os.getuid()
                and not pin.stat().st_mode & 0o077 and pin.read_bytes() == canonical(envelope),
                "different retired checkpoint")
        old_key = enrollment.credential("retired.der")
        return verify(envelope, repo, machine, old_key)
    return verify(envelope, repo, machine, public)


class History:
    """Retain just the exit, the current operation and their qualifications."""

    def __init__(self, repo, machine, detachment, saved, public):
        self.repo = repo
        self.machine = machine
        self.detachment = detachment
        self.prior = historical(saved, repo, machine, public) if saved is not None else {}
        if self.prior:
            require(self.prior["detachment"] == detachment, "different cluster exit")
        self.packages = {}
        self.anchor = None

    def receipt(self, head, run):
        entry = self.prior.get("receipts", {}).get(head)
        if entry is None:
            receipt = enrollment.download_receipt(self.repo, head, run)
        else:
            require(entry["run"] == str(run), "different checkpoint source run")
            receipt = entry["receipt"]
        require(receipt["head"] == head and receipt["machine"] == self.machine, "different checkpoint owner")
        if head == self.detachment:
            require(receipt["action"] == "detach", "missing original exit")
            self.anchor = {"run": str(run), "receipt": receipt}
        return receipt

    def restore_package(self, intent, work):
        revision = intent["revision"]
        saved = self.prior.get("packages", {}).get(revision)
        if saved is None:
            return False
        require(enrollment.proof_identity(saved) == enrollment.proof_identity(intent)
                and saved["files"].keys() == set(PROOF), "different qualification source")
        for name in PROOF:
            (work / name).write_bytes(saved["files"][name].encode())
        manifest = enrollment.read(work / "manifest.json")
        require(enrollment.digest((work / "manifest.json").read_bytes()) == intent["manifest"]
                and manifest["arch"] in ("amd64", "arm64"), "different retained manifest")
        filename = "edge-host-linux-" + manifest["arch"] + ".tar.gz"
        (work / filename).write_bytes(enrollment.legacy_download(self.repo, revision, filename, intent["archive"]))
        return True

    def remember_package(self, intent, work):
        files = {name: (work / name).read_bytes().decode() for name in PROOF}
        self.packages[intent["revision"]] = dict(enrollment.proof_identity(intent), files=files)

    def seal(self, result, head, run, private):
        require(result["head"] == head and result["machine"] == self.machine and 1 <= len(self.packages) <= 2,
                "missing host operation or qualification")
        current = {"run": str(run), "receipt": result}
        if head == self.detachment:
            require(result["action"] == "detach", "not a cluster exit")
            self.anchor = current
        require(self.anchor is not None, "missing authenticated exit receipt")
        record = dict(repository=self.repo, machine=self.machine, detachment=self.detachment,
                      head=head, packages=self.packages, receipts={self.detachment: self.anchor, head: current})
        require(len(canonical(record)) + 256 < LIMIT, "oversized host checkpoint")
        return dict(record=record, signature=enrollment.sign_bytes(DOMAIN + canonical(record), private))


def metadata(namespace, machine):
    name = "fugue-host-receipts-" + enrollment.digest(machine.encode())[:32]
    return dict(name=name, namespace=namespace, labels=LABELS)


def current(namespace, machine):
    meta = metadata(namespace, machine)
    obj = transport.kubectl("get", "configmap", meta["name"], "-n", namespace, "--ignore-not-found", "-o", "json")
    if obj is None:
        return None, None
    return unpack(meta, obj)


def unpack(meta, obj):
    actual = obj["metadata"]
    require(obj["kind"] == "ConfigMap" and meta.items() <= actual.items()
            and not actual.get("deletionTimestamp") and not actual.get("ownerReferences")
            and not obj.get("binaryData") and obj["data"].keys() == {"checkpoint.json"},
            "foreign host checkpoint")
    return actual, json.loads(obj["data"]["checkpoint.json"])


def last_observation(record, row):
    """A signed observation at a past instant, never a fresh dispatch or handoff permit."""
    head, exit_head = record["head"], record["detachment"]
    item = record["receipts"][head]
    receipt = item["receipt"]
    if receipt["action"] not in STANDALONE or receipt["action"] == "return-cluster" or "public" not in receipt:
        return None
    old = exit_declaration(exit_head)
    anchor = record["receipts"][exit_head]["receipt"]
    original = anchor["original"]
    require(anchor["action"] == "detach" and anchor["head"] == exit_head
            and old["machine"] == row["machine"] == anchor["machine"] and old["nodeUID"] == row["nodeUID"]
            and anchor["boot"] == row["bootID"] and old["bootHash"] == enrollment.digest(row["bootID"].encode())
            and original["edge_id"] == row["node"] and original["edge_group_id"] == row["group"],
            "different retained Node")
    selected = receipt["selected"]
    live = selected["live"]
    require(receipt["head"] == head and receipt["detachment"] == exit_head
            and selected["state"] in ("committed", "restored") and live["role"] == "edge"
            and live["machine"] == receipt["machine"] == row["machine"]
            and live["boot"] == receipt["boot"] != anchor["boot"], "different signed host observation")
    version = live["current"]
    summary = dict(head=head, run=item["run"], action=receipt["action"], observedAtUnix=receipt["public"]["at"],
                   bootID=live["boot"], invocation=live["invocation"], engine=version["engine"],
                   revision=version["revision"], generation=version["generation"])
    if receipt["action"] == "verify-host" and "admission" not in receipt:
        summary["withdrawal"] = verified_withdrawal(receipt)
    return summary


def report_history(snapshot, namespace, repo, query):
    # The optional inventory read must not block an unrelated release or
    # replace the mandatory exact-object read for a standalone transition.
    held = [row for row in snapshot["nodes"] if row["state"] == "held" and row["machine"]]
    if not held:
        return
    selector = ",".join(f"{key}={value}" for key, value in LABELS.items())
    try:
        items = query("configmaps", "-n", namespace, "-l", selector)
        objects = {item["metadata"]["name"]: item for item in items}
        require(len(objects) == len(items), "duplicate host checkpoint")
        public = issuer()
    except (OSError, subprocess.SubprocessError, ValueError, TypeError, KeyError, AttributeError):
        for row in held:
            row["hostEvidence"] = "unavailable"
        return
    for row in held:
        meta = metadata(namespace, row["machine"])
        obj = objects.get(meta["name"])
        if obj is None:
            continue
        try:
            _, envelope = unpack(meta, obj)
            record = historical(envelope, repo, row["machine"], public)
            summary = last_observation(record, row)
        except (OSError, subprocess.SubprocessError, ValueError, TypeError, KeyError, AttributeError):
            row["hostEvidence"] = "unverified"
            continue
        if summary is not None:
            row["lastHostObservation"] = summary


def retained(namespace, intent, repo):
    _, saved = current(namespace, intent["machine"])
    if saved is not None:
        record = historical(saved, repo, intent["machine"], issuer())
        if record["detachment"] == intent["detachment"]:
            return saved
    return None


def persist(namespace, intent, repo, head, run, envelope, receipt):
    machine = intent["machine"]
    public = issuer()
    record = verify(envelope, repo, machine, public)
    require(record["head"] == head and record["detachment"] == intent.get("detachment", head)
            and record["receipts"][head] == dict(run=str(run), receipt=receipt)
            and receipt["action"] == intent["action"] and receipt["head"] == head
            and receipt["machine"] == machine and intent["revision"] in record["packages"],
            "different host operation")
    old, saved = current(namespace, machine)
    meta = metadata(namespace, machine)
    if old:
        previous = historical(saved, repo, machine, public)
        if saved == envelope:
            return
        require(previous["head"] != head, "conflicting evidence for one host operation")
        enrollment.invoke("git", "merge-base", "--is-ancestor", previous["head"], head)
        meta.update(uid=old["uid"], resourceVersion=old["resourceVersion"])
    obj = dict(apiVersion="v1", kind="ConfigMap", metadata=meta,
               data={"checkpoint.json": canonical(envelope).decode()})
    require(enrollment.invoke("git", "ls-remote", "origin", "refs/heads/main").decode().split()
            == [head, "refs/heads/main"], "superseded host checkpoint")
    written = transport.kubectl("replace" if old else "create", "-f", "-", "-o", "json",
                                body=canonical(obj).decode())
    actual, observed = current(namespace, machine)
    require(actual and actual["uid"] == written["metadata"]["uid"] and observed == envelope
            and (not old or old["uid"] == actual["uid"]), "host checkpoint readback differs")
    print("Verified host checkpoint", head, "packages", len(record["packages"]))


def main(folder):
    enrollment.require_attempt(push=True)
    head = os.environ["FUGUE_FLEET_COMMIT"]
    require(os.environ["FUGUE_FLEET_EVENT"] == "push" and os.environ["FUGUE_FLEET_REF"] == "refs/heads/main"
            and os.environ["FUGUE_FLEET_ATTEMPT"] == "1"
            and enrollment.invoke("git", "rev-parse", "HEAD").decode().strip() == head,
            "host checkpoint requires the exact first main push")
    intent = transition(enrollment.read(enrollment.HOSTS))
    require(intent["action"] in STANDALONE | {"detach"}, "unexpected host checkpoint action")
    persist(enrollment.read(POLICY)["namespace"], intent, os.environ["FUGUE_FLEET_REPOSITORY"],
            head, os.environ["FUGUE_FLEET_RUN"], enrollment.read(folder / "checkpoint.json"),
            enrollment.read(folder / "registration.json"))


if __name__ == "__main__":
    main(Path(sys.argv[1]))
