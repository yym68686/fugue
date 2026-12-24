"""Run host qualification and public witnesses outside the publisher's trust boundary."""
from contextlib import contextmanager
import ipaddress
import json
import subprocess as sp
from pathlib import Path


NAMESPACE = "fugue-release-build"
LABEL = "fugue.pro/native-check"
KUBE = ["kubectl", "-n", NAMESPACE]


def policy(kind, selector=None):
    rules = []
    if kind not in ("qualification", "public"):
        raise ValueError("unknown isolation profile")
    if selector is not None:
        addr = ipaddress.ip_address(selector["address"])
        if kind != "public" or addr.version != 4 or not addr.is_global or addr.is_multicast:
            raise ValueError("public witness requires a public IPv4 listener")
        if "probePort" in selector:
            port = selector["probePort"]
            if type(port) is not int or not 1024 <= port <= 65535:
                raise ValueError("invalid diagnostic listener")
            ports = [port]
        else:
            ports = [80, 443]
        rules = [{"to": [{"ipBlock": {"cidr": str(addr) + "/32"}}],
                  "ports": [{"protocol": "TCP", "port": port} for port in ports]}]
    name = "native-public-listener" if selector else "native-" + kind
    return dict(apiVersion="networking.k8s.io/v1", kind="NetworkPolicy",
                metadata={"namespace": NAMESPACE, "name": name},
                spec=dict(podSelector={"matchLabels": {LABEL: kind}}, policyTypes=["Ingress", "Egress"],
                          **({"egress": rules} if rules else {})))


def pod_spec(kind, image):
    selector = {"kubernetes.io/arch": "amd64", "fugue.io/role.builder": "true"}
    security = dict(allowPrivilegeEscalation=False, readOnlyRootFilesystem=True, capabilities={"drop": ["ALL"]})
    worker = dict(name="check", image=image, command=["/bin/sh", "-c", "exec sleep 480"],
                  securityContext=security, workingDir="/tmp",
                  volumeMounts=[dict(name="scratch", mountPath="/tmp")],
                  resources=dict(requests=dict(cpu="250m", memory="256Mi"), limits=dict(cpu="2", memory="512Mi")))
    spec = dict(restartPolicy="Never", terminationGracePeriodSeconds=1, activeDeadlineSeconds=480, automountServiceAccountToken=False,
                nodeSelector=selector, enableServiceLinks=False,
                securityContext=dict(runAsNonRoot=True, runAsUser=65532, runAsGroup=65532, fsGroup=65532,
                                     seccompProfile={"type": "RuntimeDefault"}),
                volumes=[dict(name="scratch", emptyDir={"sizeLimit": "384Mi"})], containers=[worker])
    if kind == "public":
        expressions = [dict(key="fugue.io/role.edge", operator="NotIn", values=["true"]),
                       dict(key="node-role.kubernetes.io/control-plane", operator="DoesNotExist")]
        spec["affinity"] = {"nodeAffinity": {"requiredDuringSchedulingIgnoredDuringExecution":
                            {"nodeSelectorTerms": [{"matchExpressions": expressions}]}}}
    return dict(apiVersion="v1", kind="Pod",
                metadata={"generateName": "native-" + kind + "-", "labels": {LABEL: kind}}, spec=spec)


def require_isolation(kind, policies):
    expected = policy(kind)
    seen = False
    for item in policies:
        spec = item["spec"]
        if item["metadata"]["name"] == expected["metadata"]["name"]:
            if spec != expected["spec"]:
                raise ValueError("changed network isolation policy")
            seen = True
        elif spec["podSelector"].get("matchLabels", {}).get(LABEL) not in ("qualification", "public"):
            raise ValueError("review overlapping network policy before running isolated checks")
        elif spec["podSelector"]["matchLabels"][LABEL] == kind:
            raise ValueError("overlapping network isolation policy")
    if not seen:
        raise ValueError("missing network isolation policy")


@contextmanager
def isolated(kind, image, folder, selector=None):
    if (kind == "public") != (selector is not None):
        raise ValueError("external checks require exactly one sealed listener")
    policies = json.loads(sp.check_output([*KUBE, "get", "networkpolicy", "-o", "json"], timeout=30))
    require_isolation(kind, policies["items"])
    if selector is None:
        with check_pod(kind, image, folder) as cmd:
            yield cmd
        return
    allow = policy(kind, selector)
    granted = json.loads(sp.check_output([*KUBE, "create", "-f", "-", "-o", "json"],
                                        input=json.dumps(allow).encode(), timeout=30))
    name = allow["metadata"]["name"]
    try:
        if granted["spec"] != allow["spec"] or granted["metadata"]["name"] != name:
            raise ValueError("different public listener grant")
        with check_pod(kind, image, folder) as cmd:
            yield cmd
    finally:
        uid = sp.check_output([*KUBE, "get", "networkpolicy", name, "-o", "jsonpath={.metadata.uid}"],
                              text=True, timeout=30)
        if uid != granted["metadata"]["uid"]:
            raise ValueError("external verifier network policy changed")
        sp.run([*KUBE, "delete", "networkpolicy", name, "--wait=true", "--timeout=30s"], check=True, timeout=35)


@contextmanager
def check_pod(kind, image, folder):
    spec = pod_spec(kind, image)
    if not folder.is_dir() or (folder / (kind + "-pod.json")).exists():
        raise ValueError("new verifier record required")
    pod = json.loads(sp.check_output([*KUBE, "create", "-f", "-", "-o", "json"],
                                     input=json.dumps(spec).encode(), timeout=45))
    name, uid = pod["metadata"]["name"], pod["metadata"]["uid"]
    try:
        sp.run([*KUBE, "wait", "--for=condition=Ready", "--timeout=120s", "pod/" + name], timeout=135, check=True)
        live = json.loads(sp.check_output([*KUBE, "get", "pod", name, "-o", "json"], timeout=20))
        s = live["spec"]
        if (live["metadata"]["uid"] != uid or s["automountServiceAccountToken"] or s.get("hostNetwork")
                or s["containers"][0]["image"] != image or len(s["containers"]) != 1
                or s.get("initContainers") or s.get("ephemeralContainers") or len(s["volumes"]) != 1
                or "emptyDir" not in s["volumes"][0] or live["metadata"]["labels"][LABEL] != kind):
            raise ValueError("unexpected isolated Pod identity or credentials")
        if (s["nodeSelector"] != spec["spec"]["nodeSelector"] or s.get("hostPID") or s.get("hostIPC")
                or s["securityContext"]["runAsUser"] != 65532
                or s["containers"][0]["securityContext"] != spec["spec"]["containers"][0]["securityContext"]):
            raise ValueError("verifier isolation was changed")
        proof = dict(uid=uid, node=s["nodeName"], image=s["containers"][0]["image"],
                     imageID=live["status"]["containerStatuses"][0]["imageID"], isolation=kind)
        with (folder / (kind + "-pod.json")).open("x") as f:
            json.dump(proof, f)
        yield [*KUBE, "exec", "-i", name, "-c", "check", "--"]
    finally:
        sp.run([*KUBE, "delete", "pod", name, "--wait=true", "--timeout=45s"], check=True, timeout=50)
