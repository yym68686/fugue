"""Prestage token-opt-in Front identities without changing serving resources."""

import argparse
import json
from pathlib import Path
import re
import subprocess


NAME = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?")
UID = re.compile(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}")
IMAGE = re.compile(r"[a-z0-9][a-z0-9./_-]+@sha256:[a-f0-9]{64}")
MANAGER = "fugue-passive-asn-front"
RELEASE_INPUTS = (
    "deploy/environments/production/passive-asn-front-accounts/targets.json",
    "scripts/prestage_passive_asn_front_accounts.py",
    "scripts/test_prestage_passive_asn_front_accounts.py",
    ".github/workflows/ci.yml",
)


def valid(expr, value):
    return isinstance(value, str) and expr.fullmatch(value) is not None


def declaration(raw):
    if (raw.keys() != {"schema", "request", "namespace", "namespaceUID", "clusterUID", "targets"}
            or raw["schema"] != "fugue.passive-asn-front-accounts/v1"
            or type(raw["request"]) is not int or not 1 <= raw["request"] <= 1000000
            or not valid(NAME, raw["namespace"]) or not valid(UID, raw["namespaceUID"])
            or not valid(UID, raw["clusterUID"]) or not isinstance(raw["targets"], list)
            or not 1 <= len(raw["targets"]) <= 8):
        raise ValueError("invalid Front account declaration")
    for t in raw["targets"]:
        if (t.keys() != {"workload", "workloadUID", "service", "serviceUID", "image"}
                or not all(valid(NAME, t[k]) for k in ("workload", "service"))
                or not all(valid(UID, t[k]) for k in ("workloadUID", "serviceUID"))
                or not valid(IMAGE, t["image"])):
            raise ValueError("invalid Front target declaration")
    keys = ("workload", "workloadUID", "service", "serviceUID")
    if any(len({t[k] for t in raw["targets"]}) != len(raw["targets"]) for k in keys):
        raise ValueError("duplicate Front target")
    return raw


def kube(*args, body=None):
    result = subprocess.run(["kubectl", "--request-timeout=8s", *args],
                            input=json.dumps(body) if body is not None else None,
                            text=True, capture_output=True, timeout=12)
    if result.returncode:
        raise ValueError("Kubernetes " + args[0] + " failed for Front account prestage")
    return json.loads(result.stdout) if result.stdout.strip() else None


def meta(obj, expected_uid):
    m = obj["metadata"]
    if m["uid"] != expected_uid or m.get("deletionTimestamp"):
        raise ValueError("live object incarnation changed")
    return m


def owned(obj, kind, name, uid):
    refs = [r for r in obj["metadata"].get("ownerReferences", []) if r.get("controller") is True]
    return len(refs) == 1 and all(refs[0].get(k) == v for k, v in (("kind", kind), ("name", name), ("uid", uid)))


def serving_snapshot(t, ns, run):
    def get(kind, name):
        return run("get", kind, name, "-n", ns, "-o", "json")
    service = get("service", t["service"])
    m_svc = meta(service, t["serviceUID"])
    ds = get("daemonset", t["workload"])
    m_ds = meta(ds, t["workloadUID"])
    template = ds["spec"]["template"]["spec"]
    container = template["containers"]
    status = ds["status"]
    if (template.get("serviceAccountName", "default") != "default"
            or template.get("automountServiceAccountToken") is not False
            or len(container) != 1 or (container[0]["name"], container[0]["image"]) != ("edge-front", t["image"])
            or status["observedGeneration"] != m_ds["generation"]
            or any(status[k] != 1 for k in ("desiredNumberScheduled", "numberReady", "updatedNumberScheduled"))):
        raise ValueError("Front workload is not the settled credential-free predecessor")
    slices = run("get", "endpointslices", "-n", ns, "-l", "kubernetes.io/service-name=" + t["service"],
                 "-o", "json")["items"]
    if (len(slices) != 1 or slices[0]["metadata"].get("deletionTimestamp")
            or not owned(slices[0], "Service", t["service"], t["serviceUID"]) or len(slices[0]["endpoints"]) != 1):
        raise ValueError("Front Service has no exact stable EndpointSlice")
    endpoint = slices[0]["endpoints"][0]
    ref = endpoint["targetRef"]
    if ((ref["kind"], ref["namespace"]) != ("Pod", ns)
            or endpoint["conditions"] != {"ready": True, "serving": True, "terminating": False}):
        raise ValueError("Front Service does not have one serving Pod")
    pod = get("pod", ref["name"])
    m_pod = meta(pod, ref["uid"])
    selector = service["spec"]["selector"]
    runtime = pod["status"]["containerStatuses"]
    if (not selector or not all(m_pod["labels"].get(k) == v for k, v in selector.items())
            or not owned(pod, "DaemonSet", t["workload"], t["workloadUID"])
            or pod["spec"]["serviceAccountName"] != "default" or endpoint["addresses"] != [pod["status"]["podIP"]]
            or len(runtime) != 1 or runtime[0]["name"] != "edge-front" or not runtime[0]["ready"]
            or runtime[0]["imageID"].removeprefix("docker-pullable://") != t["image"]):
        raise ValueError("Front EndpointSlice does not select the exact running predecessor")
    return {"workloadUID": m_ds["uid"], "generation": m_ds["generation"],
            "serviceUID": m_svc["uid"], "serviceVersion": m_svc["resourceVersion"],
            "endpointSliceUID": slices[0]["metadata"]["uid"], "podUID": m_pod["uid"],
            "containerID": runtime[0]["containerID"], "restarts": runtime[0]["restartCount"]}


def resource(ns, t):
    return {"apiVersion": "v1", "kind": "ServiceAccount", "automountServiceAccountToken": False,
            "metadata": {"name": t["workload"], "namespace": ns,
                         "labels": {"app.kubernetes.io/managed-by": MANAGER},
                         "annotations": {"fugue.pro/front-workload-uid": t["workloadUID"]}}}


def account_uid(live, desired):
    m = live["metadata"]
    expected = desired["metadata"]
    if (live["kind"] != "ServiceAccount" or live.get("automountServiceAccountToken") is not False
            or live.get("secrets") or live.get("imagePullSecrets") or m.get("ownerReferences")
            or m.get("deletionTimestamp") or not valid(UID, m["uid"])
            or any(m[k] != expected[k] for k in ("name", "namespace", "labels", "annotations"))):
        raise ValueError("existing Front account is foreign, has credentials, or was changed")
    return m["uid"]


def no_access(ns, name, run):
    if not valid(NAME, ns) or not valid(NAME, name):
        raise ValueError("invalid diagnostic ServiceAccount identity")
    subject = f"system:serviceaccount:{ns}:{name}"
    groups = ["system:authenticated", "system:serviceaccounts", "system:serviceaccounts:" + ns]
    for verb, resource, scope in (
        ("list", "services", {"namespace": ns}), ("list", "pods", {"namespace": ns}),
        ("get", "secrets", {"namespace": ns}), ("list", "secrets", {}),
        ("create", "serviceaccounts", {"namespace": ns, "subresource": "token"}),
        ("create", "pods", {"namespace": ns, "subresource": "exec"}),
        ("patch", "daemonsets", {"namespace": ns, "group": "apps"}),
        ("create", "tokenreviews", {"group": "authentication.k8s.io"}),
    ):
        # SubjectAccessReview is an authorization query, not a persisted
        # resource or a token mint. It distinguishes denial from API errors
        # without parsing kubectl's stderr or requiring impersonation.
        request = {"apiVersion": "authorization.k8s.io/v1", "kind": "SubjectAccessReview", "spec": {
            "user": subject, "groups": groups, "resourceAttributes": {"verb": verb, "resource": resource, **scope},
        }}
        check = f"{verb} {resource}" + ("/" + scope["subresource"] if "subresource" in scope else "")
        try:
            review = run("create", "-f", "-", "-o", "json", body=request)
        except (OSError, ValueError, subprocess.SubprocessError) as exc:
            raise ValueError(f"authorization review unavailable for {subject}: {check}") from exc
        if (not isinstance(review, dict) or any(review.get(k) != request[k] for k in ("apiVersion", "kind", "spec"))
                or not isinstance(review.get("status"), dict)
                or review["status"].get("allowed") is not False or review["status"].get("evaluationError", "") != ""
                or type(review["status"].get("denied", False)) is not bool):
            raise ValueError(f"cannot prove effective permission denial for {subject}: {check}")


def require_current_release(revision, *, git=subprocess.check_output):
    if not valid(re.compile(r"[a-f0-9]{40}"), revision):
        raise ValueError("missing exact checked-out revision")
    head = git(["git", "rev-parse", "HEAD"], text=True, timeout=5).strip()
    live = git(["git", "ls-remote", "--exit-code", "origin", "refs/heads/main"], text=True, timeout=15).split()
    if (head != revision or len(live) != 2 or live[1] != "refs/heads/main"
            or not valid(re.compile(r"[a-f0-9]{40}"), live[0])):
        raise ValueError("cannot identify the checked-out release or current main")
    git(["git", "diff", "--quiet", revision, "--", *RELEASE_INPUTS], text=True, timeout=10)
    if live[0] != revision:
        git(["git", "fetch", "--no-tags", "origin", live[0]], text=True, timeout=20)
        git(["git", "merge-base", "--is-ancestor", revision, live[0]], text=True, timeout=10)
        git(["git", "diff", "--quiet", revision, live[0], "--", *RELEASE_INPUTS], text=True, timeout=10)


def prestage(config, *, apply=False, run=kube, before_write=None):
    ns = config["namespace"]
    targets = config["targets"]

    def check_cluster():
        for name, uid in (("kube-system", config["clusterUID"]), (ns, config["namespaceUID"])):
            meta(run("get", "namespace", name, "-o", "json"), uid)

    def current(target):
        return run("get", "serviceaccount", target["workload"], "-n", ns, "--ignore-not-found", "-o", "json")

    check_cluster()
    before = {t["workload"]: serving_snapshot(t, ns, run) for t in targets}
    preexisting = {}
    for t in targets:
        name = t["workload"]
        desired = resource(ns, t)
        existing = current(t)
        no_access(ns, name, run)
        if existing is None:
            dry = run("create", "--dry-run=server", "-f", "-", "-o", "json", body=desired)
            # Dry run may omit the server-generated UID.
            dry["metadata"].setdefault("uid", "00000000-0000-0000-0000-000000000000")
            account_uid(dry, desired)
        else:
            preexisting[name] = account_uid(existing, desired)

    created = {}
    if apply:
        if before_write is None:
            raise ValueError("missing current-release guard")
        check_cluster()
        if {t["workload"]: serving_snapshot(t, ns, run) for t in targets} != before:
            raise ValueError("serving snapshot changed before account creation")
        before_write()
        for t in targets:
            name = t["workload"]
            desired = resource(ns, t)
            if name not in preexisting:
                obj = run("create", "-f", "-", "-o", "json", body=desired)
                created[name] = account_uid(obj, desired)
            if account_uid(current(t), desired) != (created | preexisting)[name]:
                raise ValueError("account incarnation changed during prestage")
            no_access(ns, name, run)

    check_cluster()
    if {t["workload"]: serving_snapshot(t, ns, run) for t in targets} != before:
        raise ValueError("serving snapshot changed during account prestage")
    return {"mode": "applied" if apply else "dry-run", "request": config["request"], "created": created,
            "existing": preexisting, "unchangedServing": before}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("declaration", type=Path)
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--revision")
    args = parser.parse_args()

    try:
        if args.declaration.is_symlink() or not args.declaration.is_file():
            raise ValueError("release declaration must be a regular file")
        if args.apply and args.declaration != Path(RELEASE_INPUTS[0]):
            raise ValueError("application requires the tracked release declaration")
        config = declaration(json.loads(args.declaration.read_text()))
        result = prestage(config, apply=args.apply, before_write=lambda: require_current_release(args.revision))
        print(json.dumps(result, sort_keys=True))
    except subprocess.CalledProcessError:
        parser.exit(1, "Front diagnostic account prestage refused: cannot verify current main\n")
    except (KeyError, TypeError, OSError, ValueError, AttributeError, subprocess.TimeoutExpired) as err:
        parser.exit(1, f"Front diagnostic account prestage refused: {err}\n")


if __name__ == "__main__":
    main()
