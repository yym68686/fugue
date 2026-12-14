"""Check the TCP path that must survive an HTTP/3 policy update."""
import json
from pathlib import Path
import sys

from scripts.check_http3_ingress import allows_front, kubectl, one, require
from scripts.passive_asn_backend_policy import selects


def worker_policies(policies, worker):
    for policy in policies:
        spec = policy["spec"]
        if "Ingress" in spec.get("policyTypes", ["Ingress"]) and selects(spec["podSelector"], worker):
            yield spec


def verify_access(existing, proposed, worker, front, ports):
    """A policy update replaces the old object. Different policies are additive."""
    namespace, = {p["metadata"]["namespace"] for p in proposed}
    current = {p["metadata"]["name"]: p for p in existing
               if p["metadata"]["namespace"] == namespace and not p["metadata"].get("deletionTimestamp")}
    # The first Ingress policy changes the default for every client of the
    # Worker. That transition must be planned separately from opening UDP.
    require(any(worker_policies(current.values(), worker)), "HTTP/3 cannot introduce the first Worker ingress policy")
    changes = {p["metadata"]["name"]: p for p in proposed}
    require(len(changes) == len(proposed), "duplicate ingress policy declaration")
    effective = worker_policies((current | changes).values(), worker)
    rules = [rule for spec in effective for rule in spec.get("ingress", [])]
    require(allows_front({"ingress": rules}, front, ports),
            "proposed Worker policies do not preserve both TCP Front ports")


def main(directory, namespace):
    root = Path(directory)
    pins = json.loads((root / "ingress.json").read_text())
    resources = json.loads((root / "resources.json").read_text())["items"]
    proposed = [r for r in resources if r["kind"] == "NetworkPolicy"]
    require(proposed and all(p["metadata"]["namespace"] == namespace for p in proposed),
            "expected HTTP/3 policies in the workload namespace")
    ds = one((r for r in resources if r["kind"] == "DaemonSet"), "HTTP/3 DaemonSet")
    node = ds["spec"]["template"]["spec"]["nodeSelector"]["kubernetes.io/hostname"]
    pods = kubectl("get", "pods", "-n", namespace, "--field-selector", "spec.nodeName=" + node, "-o", "json")["items"]
    active = {p["metadata"]["uid"]: p for p in pods if not p["metadata"].get("deletionTimestamp")}
    require(pins["frontUID"] in active and pins["workerUID"] in active, "pinned Front or Worker changed")
    front, worker = active[pins["frontUID"]], active[pins["workerUID"]]
    caddy = one((c for c in worker["spec"]["containers"] if c["name"] == "caddy"), "Caddy listener")
    ports = {p["hostPort"] for p in caddy["ports"] if p.get("protocol", "TCP") == "TCP"
             and p.get("hostPort") == p["containerPort"]}
    require(len(ports) == 2, "expected both fixed Worker TCP ports")
    policies = kubectl("get", "networkpolicies", "-n", namespace, "-o", "json")
    require(not policies["metadata"].get("continue"), "incomplete ingress policy inventory")
    verify_access(policies["items"], proposed, worker["metadata"]["labels"], front["metadata"]["labels"], ports)


if __name__ == "__main__":
    main(*sys.argv[1:])
