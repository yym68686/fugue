"""Verify the serving issuer's admission before selecting an enrolled executor."""

import json
import subprocess

from scripts import prepare_passive_asn_comparison_issuer as admission
from scripts.verify_observation_rollback_floor import digest, verified_record

issuer = admission.issuer
ProvisionError = admission.ProvisionError


def issuer_release(cluster):
    component = issuer.standby.COMPONENT
    pointer, version, data, record, execution = verified_record(cluster, component)
    receipt = json.loads(data["artifact-receipt.json"])
    identity = issuer.standby.exact_component(receipt, record["configSha"])
    target = execution["forward"]
    if (not target["present"] or target["imageRef"] != identity["image"]
            or target["ociRevision"] != identity["revision"]
            or receipt["receiptDigest"] != record["artifactDigest"]
            or digest(data["forward.json"]) != target["manifestDigest"]
            or target["manifestDigest"] != record["forwardManifestDigest"]):
        raise ProvisionError("issuer release manifest differs from the verified artifact")
    manifest = json.loads(data["forward.json"])
    name, expected = admission.binding_source(manifest)
    return pointer, version, identity, name, expected


def admitted_image(raw, binding):
    rows = json.loads(raw)["bindings"]
    matched = [row for row in rows if row["name"] == binding["name"] or row["uid"] == binding["uid"]]
    if len(matched) != 1 or {**matched[0], "image": binding["image"]} != binding:
        raise ProvisionError("candidate lacks a unique current issuer binding")
    image = matched[0].get("image")
    if (not isinstance(image, str) or not admission.PINNED_IMAGE.fullmatch(image)
            or image.split("@")[0] != binding["image"].split("@")[0]):
        raise ProvisionError("candidate lacks a unique current issuer binding")
    return image


def released_image(binding):
    """Observe the last verified issuer release for scheduling only."""
    _, _, _, _, expected = issuer_release(issuer.standby.Cluster())
    return admitted_image(expected, binding)


def mounted_admission(cluster, binding):
    pointer, version, identity, name, expected = issuer_release(cluster)
    if name is not None:
        config = cluster.get("configmap", name)
        if (config.get("immutable") is not True or config.get("binaryData") or not config["metadata"].get("uid")
                or config["metadata"].get("deletionTimestamp") or config["data"] != {"bindings.json": expected}):
            raise ProvisionError("deployed diagnostic binding differs from the immutable release")
    if admitted_image(expected, binding) != binding["image"]:
        raise ProvisionError("candidate lacks a unique current issuer binding")

    def bound_template(template, _):
        issuer.active_template(template, None, binding_name=name, binding_json=expected if name is None else None)

    live = issuer.running_identity(cluster, identity, bound_template)
    service = cluster.get("service", issuer.WORKLOAD)
    admission.existing.verify_service_endpoint(cluster, service, live[2][0])
    if cluster.get("configmap", pointer)["metadata"]["resourceVersion"] != version:
        raise ProvisionError("issuer changed during candidate selection")
    return name


def candidate_binding(pod, role):
    declaration = json.loads((issuer.BASE / admission.DECLARATION).read_text())
    _, renewer, entries = admission.load_declaration(declaration)
    owners = [ref for ref in pod["metadata"]["ownerReferences"] if ref.get("controller")]
    if len(owners) != 1 or owners[0]["kind"] != "DaemonSet":
        raise ProvisionError("diagnostic candidate must have one DaemonSet owner")
    matches = [entry for entry in entries if entry[0]["uid"] == owners[0]["uid"]]
    if len(matches) != 1 or matches[0][0]["role"] != role:
        raise ProvisionError("diagnostic candidate lacks an exact role and owner admission")
    binding, selector = matches[0]
    return binding, selector, renewer


def require_admission(pod, role):
    # Ordinary single-container executors do not enroll for diagnostics.
    if not any(c["name"] == admission.RENEWER for c in pod.get("spec", {}).get("containers", [])):
        return
    try:
        cluster = issuer.standby.Cluster()
        binding, selector, renewer = candidate_binding(pod, role)
        account = cluster.get("serviceaccount", binding["serviceAccount"])
        workload = cluster.get("daemonset", binding["name"])
        admission.verify_running_backend(binding, selector, issuer.NAMESPACE, account, workload, [pod], renewer)
        return mounted_admission(cluster, binding)
    except ProvisionError as exc:
        raise ValueError("diagnostic selection blocked: " + str(exc)) from None
    except (KeyError, TypeError, ValueError, AttributeError, StopIteration, OSError, subprocess.SubprocessError):
        raise ValueError("diagnostic selection evidence is missing or malformed") from None
