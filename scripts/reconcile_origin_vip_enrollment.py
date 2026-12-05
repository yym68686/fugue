"""Advance one protected origin admission enrollment, without issuing leases."""
import argparse
import copy
import json
from pathlib import Path
import re
import subprocess
import tempfile
import time

MANAGED = "fugue-origin-admission-foundation"
BASE = "-o=json"
TARGET = re.compile(r"[A-Za-z0-9](?:[A-Za-z0-9_.-]{0,61}[A-Za-z0-9])?")
NAME = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?")
UID = re.compile(r"[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}")
COHORT = "fugue.pro/origin-replicaset-uid"
POLICY = "fugue-fugue-origin-pod-cohort"
MUTATOR = "mutatingadmissionpolicy.admissionregistration.k8s.io"
VALIDATOR = "validatingadmissionpolicy.admissionregistration.k8s.io"
NAMESPACE = "fugue-system"
LABELS = {"app.kubernetes.io/managed-by": "fugue", "fugue.pro/app-workload": "cohort-dry-run"}


def require(ok, message):
    if not ok:
        raise ValueError(message)


def validate(declaration):
    require(isinstance(declaration, dict) and set(declaration) == {"schema", "clusterUID", "target", "previousTargets"}
            and declaration["schema"] == "fugue.origin-vip-enrollment/v1", "invalid enrollment declaration")
    require(isinstance(declaration["clusterUID"], str) and UID.fullmatch(declaration["clusterUID"]), "invalid cluster UID")
    previous = declaration["previousTargets"]
    target = declaration["target"]
    require(isinstance(target, dict) and set(target) == {"tenant", "app", "namespace", "managedApp", "uid"}
            and all(isinstance(x, str) for x in target.values()), "invalid ManagedApp identity")
    require(NAME.fullmatch(target["namespace"]) and NAME.fullmatch(target["managedApp"]) and UID.fullmatch(target["uid"]),
            "enrollment requires an exact namespaced ManagedApp UID")
    pair = target["tenant"] + "/" + target["app"]
    require(isinstance(previous, list) and all(isinstance(x, str) for x in previous), "invalid enrollment predecessor targets")
    values = previous + [pair]
    require(len(values) == len(set(values)) and len(",".join(values)) <= 8192 and
            all(len(x.split("/")) == 2 and all(TARGET.fullmatch(p) for p in x.split("/")) for x in values),
            "enrollment targets must be unique exact tenant/application pairs")
    return target, previous, values


def run(argv, data=None, *, allow_denied=False):
    try:
        result = subprocess.run(argv, input=data, capture_output=True, text=True, timeout=25)
    except subprocess.TimeoutExpired:
        raise ValueError(f"{argv[0]} operation timed out; reread live state before retrying") from None
    # In particular, never surface ManagedApp objects, malformed JSON,
    # Secret data, or an API error that includes part of a Pod spec.
    if allow_denied and result.returncode and "only the cohort authority can attest an unchanged enrolled Pod owner" in result.stderr:
        return None
    require(result.returncode == 0, f"{argv[0]} {argv[1]} rejected the enrollment check or write")
    return result.stdout


def parse(raw):
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        raise ValueError("invalid enrollment response") from None


def kube(*args, data=None, allow_denied=False):
    raw = run(["kubectl", "--request-timeout=15s", *args, BASE], data, allow_denied=allow_denied)
    return parse(raw) if raw is not None else None


def get(kind, name, *flags):
    return kube("get", kind, name, *flags)


def read_application(target):
    obj = get("managedapps.fugue.pro", target["managedApp"], "-n", target["namespace"])
    meta, spec = obj["metadata"], obj["spec"]
    policy = ((spec["appSpec"].get("continuity") or {}).get("zero_downtime") or {})
    require(meta["uid"] == target["uid"] and not meta.get("deletionTimestamp") and
            spec["tenantID"] == target["tenant"] and spec["appID"] == target["app"] and
            policy.get("enabled") is True and policy.get("mode") == "safe" and policy.get("strategy") == "stable_candidate",
            "target is no longer the declared safe-rollout ManagedApp")


def verify_foundation():
    expected = {"mutatingadmissionpolicybinding.admissionregistration.k8s.io": [POLICY],
                "validatingadmissionpolicybinding.admissionregistration.k8s.io": [POLICY, "fugue-fugue-origin-service", "fugue-fugue-origin-endpoints"]}
    for kind, names in expected.items():
        for name in names:
            binding = get(kind, name)["spec"]
            require(binding.get("policyName") == name and not binding.get("matchResources") and
                    (kind.startswith("mutating") or binding.get("validationActions") == ["Deny"]),
                    "origin admission binding is missing or not enforcing the complete policy")
    for name in (POLICY, "fugue-fugue-origin-service", "fugue-fugue-origin-endpoints"):
        rule = get(VALIDATOR, name)
        status = rule.get("status", {})
        require(rule["spec"].get("failurePolicy") == "Fail" and status.get("observedGeneration") == rule["metadata"]["generation"] and
                "typeChecking" in status and not status["typeChecking"].get("expressionWarnings"),
                "origin validating foundation is not type-checked and fail-closed")


def desired_objects(allowed, mutation, required, *, live=None):
    with tempfile.NamedTemporaryFile(mode="w", suffix=".json") as values:
        json.dump({"originServiceLeaseAdmission": {"enabled": True, "targets": allowed,
                                                   "mutationTargets": mutation, "creationRequiredTargets": required}}, values)
        values.flush()
        manifest = run(["helm", "template", "fugue", "deploy/helm/fugue", "--namespace", NAMESPACE,
                        "--values", values.name, "--api-versions", "admissionregistration.k8s.io/v1beta1/MutatingAdmissionPolicy",
                        "--show-only", "templates/origin-service-admission.yaml"])
    if live is None:
        return None
    # Server dry-run supplies the same Kubernetes defaulting as a live GET.
    # Compare the two scoped policy specs after each transition. The binding
    # objects, Service/EndpointSlice fences and existing workloads are not written.
    result = {}
    for doc in re.split(r"(?m)^---\s*$", manifest):
        kind = re.search(r"(?m)^kind: (\w+)$", doc)
        if kind is None:
            continue
        for api in (MUTATOR, VALIDATOR):
            if kind[1].lower() == api.split(".", 1)[0] and f"\n  name: {POLICY}\n" in doc:
                spec = kube("create", "--dry-run=client", "--validate=false", "-f", "-", data=doc)["spec"]
                result[api] = replace_spec(live[api], spec, dry_run=True)["spec"]
    require(set(result) == {MUTATOR, VALIDATOR}, "could not render the two cohort policies")
    return result


def replace_spec(observed, wanted, *, dry_run=False):
    meta = observed["metadata"]
    obj = {"apiVersion": observed["apiVersion"], "kind": observed["kind"],
           "metadata": {key: copy.deepcopy(meta[key]) for key in ("name", "uid", "resourceVersion", "annotations", "labels") if key in meta},
           "spec": wanted}
    flags = ["--dry-run=server"] if dry_run else []
    return kube("replace", "--field-manager=" + MANAGED, *flags, "-f", "-", data=json.dumps(obj))


def creation_probe(target, tenant, app, *, supplied=False, allow_denied=False):
    # Dry-run a ReplicaSet-owned Pod; no kubelet gets a workload. Keep the
    # identity fixed across the positive and negative probes.
    labels = dict(LABELS, **{"fugue.pro/tenant-id": tenant, "fugue.pro/app-id": app})
    parent = "00000000-0000-4000-8000-000000000001"
    if supplied:
        labels[COHORT] = parent
    obj = {"apiVersion": "v1", "kind": "Pod", "metadata": {"namespace": target["namespace"], "name": "fugue-vip-enrollment-check",
           "labels": labels, "ownerReferences": [{"apiVersion": "apps/v1", "kind": "ReplicaSet", "name": "fugue-vip-enrollment-check",
                                                     "uid": parent, "controller": True}]},
           "spec": {"containers": [{"name": "origin", "image": "alpine:3.22"}]}}
    response = kube("create", "--dry-run=server", "--as=system:serviceaccount:kube-system:replicaset-controller",
                    "--as-group=system:authenticated", "--as-group=system:serviceaccounts", "--as-group=system:serviceaccounts:kube-system",
                    "-f", "-", data=json.dumps(obj), allow_denied=allow_denied)
    return (response["metadata"]["labels"].get(COHORT) if response is not None else None), parent


def verify_creation(target, all_targets, *, supplied=False):
    want = target["tenant"], target["app"]
    other = next((f"vip-probe-{i}" for i in range(len(all_targets) + 1)
                  if f"{want[0]}/vip-probe-{i}" not in all_targets and f"vip-probe-{i}/{want[1]}" not in all_targets), None)
    require(other is not None, "cannot construct an unenrolled admission control")
    for _ in range(15):
        actual, uid = creation_probe(target, *want, supplied=supplied, allow_denied=supplied)
        if actual == uid:
            break
        require(actual is None, "mutation returned a mismatched ReplicaSet identity")
        time.sleep(1)
    else:
        raise ValueError("live admission did not tag a replacement before readiness")
    require(creation_probe(target, want[0], other)[0] is None and creation_probe(target, other, want[1])[0] is None,
            "admission matched only half of the declared target")
    require(creation_probe(target, other, want[1], supplied=True, allow_denied=True)[0] is None,
            "admission let an unenrolled application supply a cohort identity")


def stages(previous, wanted):
    return [(previous, previous, previous), (wanted, previous, previous),
            (wanted, wanted, previous), (wanted, wanted, wanted)]


def stage_index(states, live):
    matches = [index for index, state in enumerate(states) if state == live]
    require(len(matches) == 1, "live cohort policy differs from the declared predecessor and every safe intermediate state")
    return matches[0]


def reconcile(declaration):
    target, previous, wanted = validate(declaration)
    require(get("namespace", "kube-system")["metadata"]["uid"] == declaration["clusterUID"], "wrong Kubernetes cluster")
    read_application(target)
    verify_foundation()
    def policy_objects():
        live = {kind: get(kind, POLICY) for kind in (MUTATOR, VALIDATOR)}
        require(all(not obj["metadata"].get("deletionTimestamp") and obj["metadata"].get("uid") and
                    obj["metadata"].get("resourceVersion") for obj in live.values()), "cohort policy lacks live CAS identity")
        return live

    baseline = policy_objects()
    states = [desired_objects(*state, live=baseline) for state in stages(previous, wanted)]
    for _ in states:
        live = policy_objects()
        require(all(obj["metadata"]["uid"] == baseline[kind]["metadata"]["uid"] for kind, obj in live.items()),
                "cohort policy was replaced during enrollment")
        current = stage_index(states, {kind: obj["spec"] for kind, obj in live.items()})
        if current == len(states) - 1:
            verify_foundation()
            verify_creation(target, wanted)
            print("Origin admission enforced for the declared application; lease issuance and traffic were not changed.")
            return
        read_application(target)
        if current == 1:
            verify_creation(target, wanted, supplied=True)
        if current == 2:
            verify_creation(target, wanted)
        changed = [kind for kind in live if live[kind]["spec"] != states[current + 1][kind]]
        require(len(changed) == 1, "enrollment may only change one policy per transition")
        kind = changed[0]
        replace_spec(live[kind], states[current + 1][kind])
        if kind == VALIDATOR:
            for _ in range(15):
                obj = get(kind, POLICY)
                status = obj.get("status", {})
                if (status.get("observedGeneration") == obj["metadata"]["generation"] and
                        "typeChecking" in status and not status["typeChecking"].get("expressionWarnings")):
                    break
                time.sleep(1)
            else:
                raise ValueError("cohort validating policy has not type-checked cleanly")
    raise ValueError("enrollment changed concurrently; no further mutation was attempted")


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("declaration", type=Path)
    cli.add_argument("--apply", action="store_true")
    args = cli.parse_args()
    try:
        value = parse(args.declaration.read_text())
        if args.apply:
            reconcile(value)
        else:
            _, previous, wanted = validate(value)
            for state in stages(previous, wanted):
                desired_objects(*state)
    except (ValueError, OSError, KeyError, TypeError) as err:
        # Errors we construct are safe; don't emit objects for schema failures.
        cli.exit(1, f"Origin VIP enrollment stopped: {err if type(err) is ValueError else 'input or API schema unavailable'}\n")


if __name__ == "__main__":
    main()
