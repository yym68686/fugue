"""Read the exact production rollback that an observation handoff would inherit."""

import hashlib
import json

from scripts.provision_observation_worker_database import ProvisionError
from scripts.verify_observation_writer_handoff import COMMIT, IMAGE, declares_artifact, matches


DIGEST = r"sha256:[a-f0-9]{64}"


def digest(raw):
    return "sha256:" + hashlib.sha256(raw.encode("utf-8")).hexdigest()


def parse_target(raw, workload, expected, verify_template=None):
    if not isinstance(raw, dict):
        raise ProvisionError("release monitor target is not an object")
    objects = raw.get("items", [raw])
    deployments = [obj for obj in objects if obj.get("kind") == "Deployment"
                   and obj.get("metadata", {}).get("name") == workload["deployment"]]
    if len(deployments) != 1 or not declares_artifact(deployments[0]["spec"]["template"], expected):
        raise ProvisionError("release monitor manifest does not identify its target")
    if verify_template is not None:
        verify_template(deployments[0]["spec"]["template"], expected)


def verified_record(provision, component):
    name = f"fugue-release-monitor-{component}"
    try:
        pointer = provision.get("configmap", name)
        metadata, pointer_data = pointer["metadata"], pointer["data"]
        state = json.loads(pointer_data["state.json"])
        record_digest = state["recordDigest"]
        config = state["configSha"]
        if (state["component"] != component or state["consecutiveFailures"] != 0
                or state.get("rollbackStatus") not in (None, "")
                or not matches(record_digest, DIGEST) or not matches(config, COMMIT)):
            raise ProvisionError("release monitor is not healthy and settled")
        record_name = f"fugue-release-record-{component}-{record_digest[7:23]}"
        if pointer_data["recordName"] != record_name:
            raise ProvisionError("release monitor pointer does not match its digest")
        immutable = provision.get("configmap", record_name)
        data = immutable["data"]
        record = json.loads(data["record.json"])
        execution = json.loads(data["execution-plan.json"])
        terminal = json.loads(data["terminal-result.json"])
        if (immutable["immutable"] is not True
                or immutable["metadata"]["labels"]["fugue.pro/component"] != component
                or record["recordDigest"] != record_digest
                or record["component"] != component or record["configSha"] != config
                or execution["component"] != component or execution["configSha"] != config
                or execution["planDigest"] != record["executionPlanDigest"]
                or terminal["component"] != component
                or terminal["status"] != "verified"
                or terminal["executionPlanDigest"] != record["executionPlanDigest"]
                or terminal["receiptDigest"] != record["terminalReceiptDigest"]):
            raise ProvisionError("release monitor record is not bound to the verified execution")
        return name, metadata["resourceVersion"], data, record, execution
    except (KeyError, TypeError, ValueError, AttributeError):
        raise ProvisionError("production rollback evidence is missing or malformed") from None


def verified_artifact(provision, component, revision, image, *, binding=None):
    """Read the original receipt from the current immutable, terminally verified release."""
    if component != "observation-worker" and not (binding and matches(component, r"edge-client-[a-z0-9-]{1,63}")):
        raise ProvisionError("unsupported diagnostic artifact")
    try:
        name, version, data, record, execution = verified_record(provision, component)
        receipt = json.loads(data["artifact-receipt.json"])
        target = execution["forward"]
        if (record["configSha"] != revision or target["present"] is not True
                or target["configSha"] != revision or target["ociRevision"] != revision or target["imageRef"] != image
                or digest(data["forward.json"]) != target["manifestDigest"]
                or target["manifestDigest"] != record["forwardManifestDigest"]
                or receipt["kind"] != "ImmutableComponentArtifactReceipt" or receipt["apiVersion"] != "release.fugue.dev/v2"
                or receipt["component"] != component or receipt["immutableRef"] != image
                or any(receipt[key] != revision for key in ("configSha", "sourceSha", "ociRevision"))
                or any(not matches(record[k], DIGEST) or record[k] != execution[k]
                       for k in ("releasePlanDigest", "artifactDigest"))
                or receipt["receiptDigest"] != record["artifactDigest"] or receipt["planDigest"] != record["releasePlanDigest"]):
            raise ProvisionError("diagnostic release differs from the verified artifact")
        if binding:
            owners = [o for o in json.loads(data["forward.json"])["items"] if o["kind"] == binding["kind"]
                      and o["metadata"]["name"] == binding["name"] and o["metadata"]["namespace"] == binding["namespace"]]
            if len(owners) != 1 or [c["image"] for c in owners[0]["spec"]["template"]["spec"]["containers"]
                                    if c["name"] == binding["container"]] != [image]:
                raise ProvisionError("diagnostic release lacks the exact bound workload")
        if provision.get("configmap", name)["metadata"]["resourceVersion"] != version:
            raise ProvisionError("release monitor pointer changed during admission")
        return receipt
    except (KeyError, TypeError, ValueError, AttributeError):
        raise ProvisionError("diagnostic artifact evidence is missing or malformed") from None


def checked_rollback(provision, component, workload, *, verify_template=None, verify_lkg_template=None, allow_absent=False):
    if component not in {"api", "controller", "observation-identity", "observation-worker", "storage-audit-worker", "hosted-dns-worker", "backup-inventory-worker", "backup-execution-worker",
                         "database-import-worker", "ssh-control", "tls-issuer", "automation-shadow-worker"}:
        raise ProvisionError("unsupported rollback component")
    try:
        name, version, data, record, execution = verified_record(provision, component)
        for field, manifest, record_key in (
            ("forward", "forward.json", "forwardManifestDigest"),
            ("lkg", "lkg.json", "lkgManifestDigest"),
        ):
            target = execution[field]
            manifest_digest = digest(data[manifest])
            if manifest_digest != record[record_key] or manifest_digest != target["manifestDigest"]:
                raise ProvisionError("release monitor target does not match its pinned manifest")
            if (field == "lkg" and allow_absent and component == "storage-audit-worker"
                    and target["present"] is False):
                absent = {"apiVersion": "release.fugue.dev/v2", "kind": "ComponentResourceSet", "items": None}
                if any(target.get(key) != "" for key in ("configSha", "manifestSha", "imageRef", "ociRevision")) or json.loads(data[manifest]) != absent:
                    raise ProvisionError("initial storage audit release has an invalid empty rollback")
                continue
            if (target["present"] is not True
                    or not matches(target["imageRef"], IMAGE)
                    or not matches(target["ociRevision"], COMMIT)):
                raise ProvisionError("release monitor target lacks a pinned manifest and image")
            expected = {**workload, "revision": target["ociRevision"], "image": target["imageRef"]}
            check = verify_lkg_template if field == "lkg" and verify_lkg_template is not None else verify_template
            parse_target(json.loads(data[manifest]), workload, expected, check)
        forward = execution["forward"]
        if forward["ociRevision"] != workload["revision"] or forward["imageRef"] != workload["image"]:
            raise ProvisionError("release monitor is tracking a different live revision")
        if provision.get("configmap", name)["metadata"]["resourceVersion"] != version:
            raise ProvisionError("release monitor pointer changed during admission")
        lkg = execution["lkg"]
        return (lkg["ociRevision"], lkg["imageRef"]) if lkg["present"] else None
    except (KeyError, TypeError, ValueError, AttributeError):
        raise ProvisionError("production rollback evidence is missing or malformed") from None
