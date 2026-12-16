"""Verify the proposed dormant backend wiring against its live predecessor."""

import argparse
import base64
from copy import deepcopy
import hashlib
import json
from pathlib import Path
import re
import subprocess

from scripts import check_unselected_dns_roll as inventory
from scripts import deploy_passive_asn_enrollment as enrollment
from scripts import passive_asn_backend_policy as network
from scripts import prepare_passive_asn_server_diagnostics as wiring
from scripts import prestage_passive_asn_front_accounts as accounts
from scripts.publish_platform_acme_lease import FILE as ACME_FILE, KEY as ACME_KEY
from scripts.prepare_observation_worker_diagnostic_wiring import DNS_NAME
from scripts.provision_observation_worker_database import UID
from scripts.verify_observation_writer_handoff import COMMIT, matches
from scripts.verify_observation_worker_enrollment import HELPER


CONTAINERS = {"front": "edge-front", "dns": "dns"}
ISSUER = "fugue-observation-identity"
TRUST = ISSUER + "-r1"
SHA256 = re.compile(r"[0-9a-f]{64}")
ACCOUNT_BASELINE = "fugue.passive-asn-front-account-baseline/v1"
ACTIVE_ACME_READERS = Path("deploy/environments/production/platform-wildcard/readers-active.json")
ACME_VOLUME = "platform-acme-txt"


def verify_prestaged_account(account, namespace, workload, workload_uid, uid):
    expected = accounts.resource(namespace, {"workload": workload, "workloadUID": workload_uid})
    if account is None or account["metadata"].get("finalizers") or accounts.account_uid(account, expected) != uid:
        raise ValueError("prestaged Front account incarnation changed")


def verify_token_free_front(spec, account, *, allow_default=False):
    # The compatibility floor adds only the explicit account name. Neither
    # its forward template nor its Git rollback may issue a Kubernetes token.
    if (spec.get("automountServiceAccountToken") is not False
            or spec.get("serviceAccountName", "default") not in ({account, "default"} if allow_default else {account})
            or spec.get("serviceAccount", spec.get("serviceAccountName", "default")) != spec.get("serviceAccountName", "default")
            or spec.get("imagePullSecrets") or spec.get("initContainers") or spec.get("ephemeralContainers")
            or len(spec["containers"]) != 1 or spec["containers"][0]["name"] != CONTAINERS["front"]
            or any(volume.get("name") in wiring.RESERVED_VOLUMES
                   or any("serviceAccountToken" in source for source in volume.get("projected", {}).get("sources", ()))
                   for volume in spec.get("volumes", ()))):
        raise ValueError("Front account baseline is not credential-free")


def verify_front_account_baseline(previous, forward, declaration, daemonset, pods, account, default_account):
    if (not isinstance(declaration, dict) or declaration.keys() != {"schema", "workloadUID", "prestageAccountUID"}
            or declaration["schema"] != ACCOUNT_BASELINE
            or not all(matches(declaration[k], UID) for k in ("workloadUID", "prestageAccountUID"))):
        raise ValueError("invalid Front account baseline declaration")
    base = deepcopy(previous)
    [workload] = base["items"]
    meta, spec = workload["metadata"], workload["spec"]
    live, status = daemonset["metadata"], daemonset["status"]
    retired = daemonset['spec'].get('template', {}).get('spec', {}).get('nodeSelector') == {'fugue.io/retired-slot': 'true'}
    if retired:
        controller_ready = (all(status.get(k) == 0 for k in ('desiredNumberScheduled', 'currentNumberScheduled', 'numberReady', 'numberMisscheduled'))
                            and all(status.get(k, 0) == 0 for k in ('updatedNumberScheduled', 'numberAvailable', 'numberUnavailable')))
    else:
        controller_ready = all(status.get(k) == 1 for k in ('desiredNumberScheduled', 'numberReady', 'updatedNumberScheduled'))
    ns, name = meta["namespace"], meta["name"]
    if (workload["kind"] != "DaemonSet" or daemonset["kind"] != "DaemonSet"
            or (live["namespace"], live["name"], live["uid"]) != (ns, name, declaration["workloadUID"])
            or live.get("deletionTimestamp") or spec["selector"] != daemonset["spec"]["selector"]
            or status.get("observedGeneration") != live["generation"]
            or not controller_ready):
        raise ValueError("Front account baseline predecessor changed")
    rollback_spec = spec["template"]["spec"]
    verify_token_free_front(rollback_spec, name, allow_default=True)
    if rollback_spec.get("serviceAccountName", "default") != "default":
        raise ValueError("Front account baseline requires the default account in Git rollback")
    rollback_spec["serviceAccountName"] = name
    if base != forward:
        raise ValueError("Front account baseline may only pin the existing ServiceAccount")
    verify_prestaged_account(account, ns, name, live["uid"], declaration["prestageAccountUID"])
    if (default_account["kind"] != "ServiceAccount"
            or (default_account["metadata"]["namespace"], default_account["metadata"]["name"]) != (ns, "default")
            or default_account["metadata"].get("deletionTimestamp") or default_account.get("imagePullSecrets")
            or default_account.get("secrets")):
        raise ValueError("Front default rollback account is not credential-free")
    verify_token_free_front(daemonset["spec"]["template"]["spec"], name)
    labels = spec["selector"]["matchLabels"]
    if not labels or spec["selector"].keys() != {"matchLabels"}:
        raise ValueError("Front account baseline requires a narrow Pod selector")
    matching = [p for p in pods if p["metadata"]["namespace"] == ns
             and all(p["metadata"].get("labels", {}).get(k) == v for k, v in labels.items())]
    if retired:
        if matching:
            raise ValueError("retired Front still has Pods")
        return {"backendUID": live["uid"], "generation": live["generation"], "retired": True,
                "accountUID": account["metadata"]["uid"], "defaultAccountUID": default_account["metadata"]["uid"]}
    [pod] = matching
    pod_meta = pod["metadata"]
    owners = [(x["kind"], x["name"], x["uid"]) for x in pod_meta.get("ownerReferences", ()) if x.get("controller") is True]
    if (pod_meta.get("deletionTimestamp") or owners != [("DaemonSet", name, live["uid"])]
            or not any(c["type"] == "Ready" and c["status"] == "True" for c in pod["status"]["conditions"])):
        raise ValueError("Front account baseline Pod changed")
    verify_token_free_front(pod["spec"], name)
    return {"backendUID": live["uid"], "generation": live["generation"], "podUID": pod_meta["uid"],
            "accountUID": account["metadata"]["uid"], "defaultAccountUID": default_account["metadata"]["uid"]}


def load_declaration(declaration):
    fields = {"schema", "role", "issuerRevision", "renewerImage"}
    if not isinstance(declaration, dict):
        raise ValueError("invalid diagnostic backend stage declaration")
    schema = declaration.get("schema")
    if schema == "fugue.passive-asn-backend-stage/v2":
        fields.update(("issuerImage", "issuerBinding"))
        if "platformACMEReader" in declaration:
            reader = declaration["platformACMEReader"]
            if (declaration.get("role") != "dns" or not isinstance(reader, dict)
                    or reader.keys() != {"configMap", "publicKey"} or not matches(reader["configMap"], DNS_NAME)
                    or not isinstance(reader["publicKey"], str)
                    or not re.fullmatch(r"[A-Za-z0-9+/]{43}=", reader["publicKey"])
                    or len(base64.b64decode(reader["publicKey"], validate=True)) != 32):
                raise ValueError("invalid isolated platform ACME DNS reader")
            fields.add("platformACMEReader")
        if "prestageAccountUID" in declaration:
            if declaration.get("role") != "front" or not matches(declaration["prestageAccountUID"], UID):
                raise ValueError("invalid prestaged Front account UID")
            fields.add("prestageAccountUID")
    elif schema != "fugue.passive-asn-backend-stage/v1":
        raise ValueError("invalid diagnostic backend stage declaration")
    if (declaration.keys() != fields
            or declaration["role"] not in CONTAINERS or not matches(declaration["issuerRevision"], COMMIT)
            or not matches(declaration["renewerImage"], HELPER)):
        raise ValueError("invalid diagnostic backend stage declaration")
    if schema == "fugue.passive-asn-backend-stage/v1":
        return enrollment.WORKER_V2_BINDINGS, declaration["renewerImage"], None
    binding = declaration["issuerBinding"]
    if (not matches(declaration["issuerImage"], HELPER) or not isinstance(binding, dict)
            or binding.keys() != {"name", "sha256"}
            or (binding["name"] is not None and (not matches(binding["name"], DNS_NAME)
                or not binding["name"].startswith(enrollment.WORKER_V2_BINDINGS + "-")))
            or not matches(binding["sha256"], SHA256)):
        raise ValueError("invalid diagnostic backend stage issuer binding")
    return binding["name"], declaration["issuerImage"], binding["sha256"]


def verify_issuer_binding(binding, name, digest, namespace, workload, workload_uid):
    metadata = binding["metadata"]
    data = binding.get("data", {})
    raw = data.get("bindings.json")
    if (binding.get("kind") != "ConfigMap" or (metadata["namespace"], metadata["name"]) != (namespace, name)
            or metadata.get("deletionTimestamp") or not matches(metadata.get("uid"), UID) or binding.get("immutable") is not True
            or binding.get("binaryData") or data.keys() != {"bindings.json"}):
        raise ValueError("deployed issuer binding is not the exact reviewed immutable projection")
    verify_binding_document(raw, digest, namespace, workload, workload_uid)
    return metadata["uid"]


def verify_binding_document(raw, digest, namespace, workload, workload_uid):
    if not isinstance(raw, str) or len(raw.encode()) > 65536 or hashlib.sha256(raw.encode()).hexdigest() != digest:
        raise ValueError("deployed issuer binding is not the exact reviewed immutable projection")
    payload = json.loads(raw)
    entries = payload["bindings"]
    if (payload.keys() != {"schema", "bindings"} or payload["schema"] != "fugue.passive-asn-diagnostic-binding/v1"
            or not isinstance(entries, list) or not 1 <= len(entries) <= 64
            or any(row["namespace"] == namespace and (
                row["uid"] == workload_uid or (row["kind"] == "DaemonSet" and row["name"] == workload)
                or row["serviceAccount"] == workload)
                for row in entries)):
        raise ValueError("diagnostic backend is already admitted or the issuer binding is invalid")


def add_acme_reader(spec, reader):
    """Project signed TXT into DNS only; provisioning is a separate lane."""
    server = spec["containers"][0]
    mount_path = ACME_FILE.rsplit("/", 1)[0]
    env_names = ("FUGUE_DNS_PLATFORM_ACME_LEASE_FILE", "FUGUE_DNS_PLATFORM_ACME_PUBLIC_KEY")
    if (any(e["name"] in env_names for e in server.get("env", ()))
            or any(m["name"] == ACME_VOLUME or m["mountPath"].rstrip("/") == mount_path
                   or m["mountPath"].startswith(mount_path + "/")
                   or mount_path.startswith(m["mountPath"].rstrip("/") + "/")
                   for m in server.get("volumeMounts", ()))
            or any(v["name"] == ACME_VOLUME or v.get("configMap", {}).get("name") == reader["configMap"]
                   or any(row.get("configMap", {}).get("name") == reader["configMap"]
                          for row in v.get("projected", {}).get("sources", ())) for v in spec.get("volumes", ()))):
        raise ValueError("platform ACME projection conflicts with existing DNS mounts or environment")
    server.setdefault("env", []).extend([{"name": env_names[0], "value": ACME_FILE},
                                         {"name": env_names[1], "value": reader["publicKey"]}])
    server.setdefault("volumeMounts", []).append({"name": ACME_VOLUME, "mountPath": mount_path, "readOnly": True})
    spec.setdefault("volumes", []).append({"name": ACME_VOLUME, "configMap": {
        "name": reader["configMap"], "optional": True, "items": [{"key": ACME_KEY, "path": ACME_KEY}]}})


def verify_acme_standby(reader, active, namespace, workload, workload_uid, existing):
    if (active.get("schema") != "fugue.platform-acme-readers/v1" or active.get("namespace") != namespace
            or active.get("public_key") != reader["publicKey"] or not active.get("readers")
            or existing["items"] or existing.get("metadata", {}).get("continue")
            or any(row["workload"] == workload or row["workload_uid"] == workload_uid
                   or row["config_map"] == reader["configMap"] for row in active["readers"])):
        raise ValueError("platform ACME standby requires the current signer and an unused private projection")


def plan(previous, declaration, daemonset, pods, policies, account, issuer, trust, binding=None):
    binding_name, issuer_image, binding_digest = load_declaration(declaration)
    role = declaration["role"]
    meta, status, current = (daemonset[k] for k in ("metadata", "status", "spec"))
    namespace, workload = meta["namespace"], meta["name"]
    if (meta.get("deletionTimestamp") or status.get("observedGeneration") != meta["generation"]
            or any(status.get(k) != 1 for k in ("desiredNumberScheduled", "numberReady", "updatedNumberScheduled"))):
        raise ValueError("diagnostic predecessor is not a settled standby")
    issuer_meta = issuer["metadata"]
    issuer_status = issuer["status"]
    issuer_spec = issuer["spec"]["template"]["spec"]
    if (issuer.get("kind") != "Deployment" or issuer_meta["name"] != ISSUER
            or issuer_meta["namespace"] != namespace or issuer_meta.get("deletionTimestamp")
            or issuer_meta.get("annotations", {}).get("fugue.pro/production-config-sha") != declaration["issuerRevision"]
            or issuer_status.get("observedGeneration") != issuer_meta["generation"]
            or any(issuer_status.get(k) != 1 for k in ("replicas", "readyReplicas", "updatedReplicas"))
            or [(c["name"], c["image"]) for c in issuer_spec["containers"]] !=
               [("observation-identity", issuer_image)]
            or [volume["configMap"]["name"] for volume in issuer_spec["volumes"] if volume["name"] == "bindings"] !=
               ([] if binding_name is None else [binding_name])):
        raise ValueError("diagnostic helper is not the verified deployed issuer image")
    binding_uid = None
    if binding_name is None:
        if binding is not None:
            raise ValueError("ambiguous diagnostic issuer binding")
        raw = enrollment.inline_binding(issuer_spec)
        verify_binding_document(raw, binding_digest, namespace, workload, meta["uid"])
        enrollment.active_template(issuer["spec"]["template"], None, binding_name=None, binding_json=raw)
    elif binding_digest is not None:
        if binding is None:
            raise ValueError("exact deployed issuer binding is missing")
        binding_uid = verify_issuer_binding(binding, binding_name, binding_digest, namespace, workload, meta["uid"])
    if (trust.get("kind") != "ConfigMap" or trust["metadata"]["name"] != TRUST or trust["metadata"]["namespace"] != namespace
            or trust["metadata"].get("deletionTimestamp") or trust.get("immutable") is not True
            or trust.get("binaryData") or set(trust["data"]) != {"diagnostic-ca.crt", "issuer-tls-ca.crt"}
            or any(not data.startswith("-----BEGIN CERTIFICATE-----") or len(data) > 4096 for data in trust["data"].values())):
        raise ValueError("diagnostic public roots do not match the immutable trust projection")

    expected = deepcopy(previous)
    [base] = [obj for obj in expected["items"] if obj["kind"] == "DaemonSet"]
    if (base["metadata"]["name"] != workload or base["metadata"]["namespace"] != namespace
            or base["spec"]["selector"] != current["selector"]):
        raise ValueError("backend release selector or identity differs from the live predecessor")
    spec = base["spec"]["template"]["spec"]
    live_spec = current["template"]["spec"]
    if live_spec.get("serviceAccountName", "default") != spec.get("serviceAccountName", "default"):
        raise ValueError("backend predecessor account changed")
    prestage_uid = declaration.get("prestageAccountUID")
    if prestage_uid is not None and spec.get("serviceAccountName") == workload:
        if any(obj["kind"] == "ServiceAccount" for obj in expected["items"]):
            raise ValueError("prestaged Front account is already owned by the component")
        verify_prestaged_account(account, namespace, workload, meta["uid"], prestage_uid)
        verify_token_free_front(spec, workload)
        verify_token_free_front(live_spec, workload)
    elif spec.get("serviceAccountName", "default") == "default":
        if role != "front" or any(obj["kind"] == "ServiceAccount" for obj in expected["items"]):
            raise ValueError("cannot adopt an unexpected diagnostic ServiceAccount")
        spec["serviceAccountName"] = workload
        dedicated = accounts.resource(namespace, {"workload": workload, "workloadUID": meta["uid"]})
        if prestage_uid is None and account is None:
            expected["items"].append(dedicated)
        elif prestage_uid is not None and account is not None:
            # A prestaged identity is not part of this component's rollback set.
            # Verify the exact credential-free account without taking ownership.
            verify_prestaged_account(account, namespace, workload, meta["uid"], prestage_uid)
        else:
            raise ValueError("cannot adopt an unexpected diagnostic ServiceAccount")
    else:
        if prestage_uid is not None:
            raise ValueError("prestaged Front account is already in use")
        if (spec["serviceAccountName"] != workload or account is None or account["metadata"]["name"] != workload
                or account["metadata"]["namespace"] != namespace or account["metadata"].get("deletionTimestamp")
                or account.get("automountServiceAccountToken") is not False
                or account.get("secrets") or account.get("imagePullSecrets")):
            raise ValueError("diagnostic backend account is not credential-free")

    expected = wiring.prepare(expected, kind="DaemonSet", workload=workload, container=CONTAINERS[role],
                              role=role, account=workload, renewer_image=declaration["renewerImage"],
                              trust=TRUST, origin=f"https://{ISSUER}.{namespace}.svc:8443")
    if (reader := declaration.get("platformACMEReader")) is not None:
        target_spec = next(obj for obj in expected["items"] if obj["kind"] == "DaemonSet")
        add_acme_reader(target_spec["spec"]["template"]["spec"], reader)
    target = deepcopy(next(obj for obj in expected["items"] if obj["kind"] == "DaemonSet"))
    target["metadata"]["uid"] = meta["uid"]
    policy = network.plan(target, policies, pods, role=role)
    expected["items"].append(policy)
    # Match the release decoder's canonical resource identity order.
    expected["items"].sort(key=lambda obj: (obj["apiVersion"], obj["kind"],
                                            obj["metadata"]["namespace"], obj["metadata"]["name"]))
    evidence = {"backendUID": meta["uid"], "generation": meta["generation"], "policy": policy["metadata"]["name"],
                "issuerUID": issuer_meta["uid"], "issuerGeneration": issuer_meta["generation"],
                "trustUID": trust["metadata"]["uid"], "accountUID": account["metadata"]["uid"] if account is not None else None}
    if binding_uid is not None:
        evidence["issuerBindingUID"] = binding_uid
    elif binding_name is None:
        evidence["issuerBindingDigest"] = binding_digest
    return expected, evidence


def verify(previous, forward, declaration, daemonset, pods, policies, account, issuer, trust, binding=None):
    expected, evidence = plan(previous, declaration, daemonset, pods, policies, account, issuer, trust, binding)
    if expected != forward:
        raise ValueError("backend rollout changes resources beyond the reviewed diagnostic wiring")
    return evidence


def verify_reviewed_issuer(declaration, backend_admission, comparison_admission=None):
    binding_name, _, _ = load_declaration(declaration)
    if binding_name is None:
        from scripts import prepare_passive_asn_comparison_issuer as admission
        name, helper, _ = admission.load_declaration(backend_admission)
        if name is not None or helper != declaration["renewerImage"]:
            raise ValueError("expected a reviewed Pod-bound issuer and exact diagnostic helper")
        return
    if (not isinstance(backend_admission, dict)
            or backend_admission.get("schema") != "fugue.passive-asn-backend-admission/v1"
            or backend_admission.get("renewerImage") != declaration["renewerImage"]):
        raise ValueError("diagnostic helper differs from the reviewed backend admission")
    if backend_admission.get("bindingName") == binding_name:
        return
    # The comparison-only issuer atom changes the Worker recipient, not the
    # approved backend helper. plan() still pins the exact live issuer image,
    # mounted ConfigMap and immutable digest, and forbids already admitted Pods.
    if (not isinstance(comparison_admission, dict)
            or comparison_admission.get("schema") != "fugue.passive-asn-comparison-binding/v1"
            or comparison_admission.get("bindingName") != binding_name
            or not binding_name.startswith(enrollment.WORKER_V2_BINDINGS + "-compare-")):
        raise ValueError("diagnostic stage does not name a reviewed issuer binding")


def observe(previous, forward, declaration, namespace, workload, *, read=inventory.kubectl, access=accounts.kube):
    binding_name, _, binding_digest = load_declaration(declaration)
    if binding_digest is not None:
        backends = enrollment.BASE / "backend-admission.json"
        compare = enrollment.BASE / "comparison-worker-binding.json"
        verify_reviewed_issuer(declaration, json.loads(backends.read_text()),
                               json.loads(compare.read_text()) if compare.is_file() else None)

    def get(resource, name):
        return read("get", resource, name, "-n", namespace, "-o", "json")

    def snapshot():
        daemonset = get("daemonset", workload)
        pod_list = read("get", "pods", "-n", namespace, "-o", "json")
        policy_list = read("get", "networkpolicies", "-n", namespace, "-o", "json")
        if any(obj.get("metadata", {}).get("continue") for obj in (pod_list, policy_list)):
            raise ValueError("diagnostic backend inventory is incomplete")
        # The plan distinguishes a newly created Front account from an
        # explicitly pinned prestaged account outside the component's custody.
        service_accounts = read("get", "serviceaccounts", "-n", namespace,
                                "--field-selector=metadata.name=" + workload, "-o", "json")
        if service_accounts.get("metadata", {}).get("continue") or len(service_accounts["items"]) > 1:
            raise ValueError("diagnostic ServiceAccount inventory is ambiguous")
        if (reader := declaration.get("platformACMEReader")) is not None:
            existing = read("get", "configmaps", "-n", namespace,
                            "--field-selector=metadata.name=" + reader["configMap"], "-o", "json")
            verify_acme_standby(reader, json.loads(ACTIVE_ACME_READERS.read_text()), namespace,
                                workload, daemonset["metadata"]["uid"], existing)
        return verify(previous, forward, declaration, daemonset, pod_list["items"], policy_list["items"],
                      next(iter(service_accounts["items"]), None), get("deployment", ISSUER), get("configmap", TRUST),
                      get("configmap", binding_name) if binding_digest is not None and binding_name is not None else None)

    accounts.no_access(namespace, workload, access)
    first = snapshot()
    if snapshot() != first:
        raise ValueError("diagnostic backend stage changed during verification")
    return first


def observe_front_account_baseline(previous, forward, declaration, namespace, workload, *,
                                   read=inventory.kubectl, access=accounts.kube):
    def get(resource, name):
        return read("get", resource, name, "-n", namespace, "-o", "json")

    def snapshot():
        pods = read("get", "pods", "-n", namespace, "-o", "json")
        if pods.get("metadata", {}).get("continue"):
            raise ValueError("Front account baseline Pod inventory is incomplete")
        return verify_front_account_baseline(previous, forward, declaration, get("daemonset", workload),
                                             pods["items"], get("serviceaccount", workload),
                                             get("serviceaccount", "default"))

    for name in (workload, "default"):
        accounts.no_access(namespace, name, access)
    first = snapshot()
    if snapshot() != first:
        raise ValueError("Front account baseline changed during verification")
    return first


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("previous", type=Path)
    parser.add_argument("forward", type=Path)
    parser.add_argument("declaration", type=Path)
    parser.add_argument("--namespace", required=True)
    parser.add_argument("--workload", required=True)
    parser.add_argument("--account-baseline", action="store_true")
    args = parser.parse_args()
    try:
        observe_state = observe_front_account_baseline if args.account_baseline else observe
        result = observe_state(*(json.loads(path.read_text()) for path in (args.previous, args.forward, args.declaration)),
                               args.namespace, args.workload)
        print(json.dumps(result, sort_keys=True))
    except (KeyError, TypeError, OSError, ValueError, AttributeError, subprocess.SubprocessError) as exc:
        parser.exit(1, f"diagnostic backend stage refused: {exc}\n")


if __name__ == "__main__":
    main()
