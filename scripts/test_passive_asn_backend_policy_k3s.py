"""Exercise reviewed Front and DNS ingress only on disposable K3s."""

from copy import deepcopy
import json
import os
import subprocess
import time
import unittest
from uuid import uuid4

from scripts import passive_asn_backend_policy as network, test_passive_asn_backend_policy as fixtures


SERVER = r"""
import socket, threading
def listen(kind, port):
    with socket.socket(socket.AF_INET, kind) as listener:
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind(('0.0.0.0', port))
        if kind == socket.SOCK_DGRAM:
            while True:
                body, address = listener.recvfrom(32)
                listener.sendto(body, address)
        listener.listen()
        while True:
            connection, address = listener.accept()
            with connection:
                connection.sendall(b'ok')
import sys
for target in sys.argv[1:]:
    protocol, port = target.split(':')
    kind = socket.SOCK_DGRAM if protocol == 'UDP' else socket.SOCK_STREAM
    threading.Thread(target=listen, args=(kind, int(port)), daemon=True).start()
threading.Event().wait()
"""

CLIENT = r"""
import errno, socket, sys
kind = socket.SOCK_DGRAM if sys.argv[2] == 'UDP' else socket.SOCK_STREAM
try:
    with socket.socket(socket.AF_INET, kind) as connection:
        connection.settimeout(1.0)
        connection.connect((sys.argv[1], int(sys.argv[3])))
        if kind == socket.SOCK_DGRAM:
            connection.send(b'ok')
        print('reachable' if connection.recv(2) == b'ok' else 'wrong-response')
except TimeoutError:
    print('filtered')
except OSError as error:
    if error.errno not in (errno.ECONNREFUSED, errno.EHOSTUNREACH, errno.ENETUNREACH, errno.EACCES, errno.EPERM):
        raise
    print('filtered')
"""


@unittest.skipUnless(os.environ.get("FUGUE_TEST_PASSIVE_ASN_K3S_IMAGE"), "disposable K3s transport test not enabled")
class DisposableK3sPolicyTest(unittest.TestCase):
    def test_dns_business_traffic_and_diagnostic_isolation(self):
        self.prove_policy("dns", 7834)

    def test_front_business_traffic_and_diagnostic_isolation(self):
        self.prove_policy("front", 7831)

    def prove_policy(self, role, health_port):
        # Docker exec never uses the host's active kubeconfig.
        container = os.environ.get("FUGUE_TEST_PASSIVE_ASN_K3S_CONTAINER", "")
        self.assertRegex(container, r"^fugue-asn-network-rehearsal-[a-z0-9-]+$")
        image = os.environ["FUGUE_TEST_PASSIVE_ASN_K3S_IMAGE"]
        self.assertRegex(image, r"^[a-z0-9][a-z0-9./:_-]*@sha256:[a-f0-9]{64}$")

        def kube(*args, body=None):
            result = subprocess.run(["docker", "exec", "-i", container, "kubectl", "--request-timeout=6s", *args],
                                    input=body, text=True, capture_output=True, timeout=15)
            if result.returncode:
                self.fail(f"K3s {args[:4]} failed: {result.stderr.strip()}")
            return result.stdout.strip()

        ns = "asn-rehearsal-" + uuid4().hex[:10]
        foreign = ns + "-foreign"
        for name in (ns, foreign):
            kube("create", "namespace", name)
            self.addCleanup(kube, "delete", "namespace", name, "--wait=false")

        def apply(obj):
            kube("apply", "-f", "-", body=json.dumps(obj))

        for namespace in (ns, foreign):
            apply({"apiVersion": "v1", "kind": "ServiceAccount",
                   "metadata": {"name": "rehearsal", "namespace": namespace},
                   "automountServiceAccountToken": False})

        fixture = fixtures.BackendPolicyTest()
        fixture.setUp()
        forward = deepcopy(fixture.forward)
        forward["metadata"]["namespace"] = ns
        public_ports = network.BUSINESS_PORTS[role]
        ports = sorted(public_ports | {("TCP", 9443)})
        main = forward["spec"]["template"]["spec"]["containers"][0]
        main["ports"] = [{"containerPort": p, "protocol": protocol} for protocol, p in sorted(public_ports)] + [main["ports"][-1]]
        labels = forward["spec"]["template"]["metadata"]["labels"]
        daemon = {"apiVersion": "apps/v1", "kind": "DaemonSet",
                  "metadata": {"namespace": ns, "name": forward["metadata"]["name"]},
                  "spec": {"selector": forward["spec"]["selector"], "template": {"metadata": {"labels": labels},
                           "spec": {"serviceAccountName": "rehearsal", "automountServiceAccountToken": False, "containers": [
                               {"name": "server", "image": image,
                                "command": ["python3", "-u", "-c", SERVER, *(f"{protocol}:{p}" for protocol, p in ports)],
                                "readinessProbe": {"tcpSocket": {"port": health_port}}},
                           ]}}}}
        apply(daemon)
        serving = "current-serving"
        apply({"apiVersion": "v1", "kind": "Service", "metadata": {"name": serving, "namespace": ns},
               "spec": {"selector": daemon["spec"]["selector"]["matchLabels"], "ports": [
                   {"name": f"public-{protocol.lower()}-{p}", "port": p, "targetPort": p, "protocol": protocol}
                   for protocol, p in sorted(public_ports)]}})
        service_ip = json.loads(kube("-n", ns, "get", "service", serving, "-o", "json"))["spec"]["clusterIP"]
        live = json.loads(kube("-n", ns, "get", "daemonset", daemon["metadata"]["name"], "-o", "json"))
        forward["metadata"]["uid"] = live["metadata"]["uid"]
        for namespace, name, peer_labels in ((ns, "worker", network.WORKER_LABELS), (ns, "untrusted", {}),
                                             (foreign, "worker-lookalike", network.WORKER_LABELS)):
            apply({"apiVersion": "v1", "kind": "Pod", "metadata": {"namespace": namespace, "name": name,
                                                                       "labels": peer_labels},
                   "spec": {"serviceAccountName": "rehearsal", "automountServiceAccountToken": False, "containers": [
                       {"name": "client", "image": image, "command": ["sleep", "300"]},
                   ]}})

        def inventory(kind):
            return json.loads(kube("-n", ns, "get", kind, "-o", "json"))["items"]

        deadline = time.monotonic() + 80
        while True:
            pods = inventory("pods")
            other = json.loads(kube("-n", foreign, "get", "pods", "-o", "json"))["items"]
            if len(pods) == 3 and len(other) == 1 and all(any(c["type"] == "Ready" and c["status"] == "True"
                    for c in p["status"].get("conditions", [])) for p in pods + other):
                break
            self.assertLess(time.monotonic(), deadline, "rehearsal workloads did not reach Ready")
            time.sleep(2)
        server = next(p for p in pods if network.selects(daemon["spec"]["selector"], p["metadata"]["labels"]))
        ip = server["status"]["podIP"]

        def connect(namespace, pod, protocol, port, address=ip):
            return kube("-n", namespace, "exec", pod, "--", "python3", "-c", CLIENT, address, protocol, str(port))

        peers = ((ns, "worker"), (ns, "untrusted"), (foreign, "worker-lookalike"))
        for namespace, pod in peers:
            self.assertEqual(connect(namespace, pod, "TCP", 9443), "reachable")
            for protocol, port in public_ports:
                self.assertEqual(connect(namespace, pod, protocol, port, service_ip), "reachable")
        apply(network.plan(forward, inventory("networkpolicies"), pods, role=role))
        deadline = time.monotonic() + 25
        while True:
            result = connect(ns, "untrusted", "TCP", 9443)
            if result == "filtered":
                break
            self.assertLess(time.monotonic(), deadline, "K3s did not enforce diagnostic ingress isolation")
            time.sleep(1)
        for namespace, pod in peers:
            for protocol, port in public_ports:
                self.assertEqual(connect(namespace, pod, protocol, port), "reachable", (namespace, pod, protocol, port))
                self.assertEqual(connect(namespace, pod, protocol, port, service_ip), "reachable",
                                 (namespace, pod, protocol, port, "service"))
            self.assertEqual(connect(namespace, pod, "TCP", 9443),
                             "reachable" if (namespace, pod) == (ns, "worker") else "filtered")
