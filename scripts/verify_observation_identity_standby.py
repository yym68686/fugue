"""Prove an isolated, credential-free issuer rejects enrollment on the deployed Pod."""

import argparse
import base64
from contextlib import contextmanager
import http.client
import json
from pathlib import Path
import re
import selectors
import ssl
import subprocess

from scripts.provision_observation_worker_database import NAME, ProvisionError
from scripts.verify_observation_writer_handoff import COMMIT, IMAGE, matches, verify_workload


COMPONENT = "observation-identity"
WORKLOAD = "fugue-" + COMPONENT
NAMESPACE = "fugue-system"
LABELS = {"app.kubernetes.io/component": COMPONENT}


class Cluster:
    command = ["kubectl", "-n", NAMESPACE, "--request-timeout=15s"]

    def kube(self, *args):
        return subprocess.run([*self.command, *args], timeout=20, check=True,
                              capture_output=True, text=True).stdout

    def get(self, kind, name):
        return json.loads(self.kube("get", kind, name, "-o", "json"))


def exact_component(receipt, revision):
    image = receipt["immutableRef"]
    if (receipt["apiVersion"] != "release.fugue.dev/v2" or receipt["kind"] != "ImmutableComponentArtifactReceipt"
            or receipt["component"] != COMPONENT or not matches(revision, COMMIT) or not matches(image, IMAGE)
            or image.split("@") != ["ghcr.io/yym68686/" + WORKLOAD, receipt["topDigest"]]
            or not all(receipt[field] == revision for field in ("sourceSha", "configSha", "ociRevision"))):
        raise ProvisionError("issuer artifact does not match the exact release")
    return {"deployment": WORKLOAD, "container": COMPONENT, "revision": revision, "image": image, "replicas": 1}


def verify_template(template, _):
    spec = template["spec"]
    containers = spec["containers"]
    if (any(template["metadata"].get("labels", {}).get(key) != value for key, value in LABELS.items())
            or spec.get("automountServiceAccountToken") is not False or spec.get("serviceAccountName") != WORKLOAD
            or any(spec.get(key) for key in ("volumes", "initContainers", "ephemeralContainers",
                                             "hostNetwork", "hostPID", "hostIPC", "imagePullSecrets"))
            or len(containers) != 1
            or containers[0].get("args") != ["issuer", "--deny-all", "--listen=:8443"]
            or any(containers[0].get(key) for key in ("command", "env", "envFrom", "volumeMounts", "volumeDevices"))
            or containers[0].get("securityContext", {}).get("allowPrivilegeEscalation") is not False
            or containers[0]["securityContext"].get("readOnlyRootFilesystem") is not True
            or containers[0]["securityContext"].get("privileged")):
        raise ProvisionError("standby issuer workload is not unprivileged and credential-free")


def verify_isolation(cluster):
    policy = cluster.get("networkpolicy", WORKLOAD)["spec"]
    account = cluster.get("serviceaccount", WORKLOAD)
    if (account.get("automountServiceAccountToken") is not False or account.get("secrets")
            or policy["podSelector"] != {"matchLabels": LABELS}
            or sorted(policy["policyTypes"]) != ["Egress", "Ingress"]
            or policy.get("ingress") or policy.get("egress")):
        raise ProvisionError("standby issuer isolation does not match its declaration")


def probe(port, csr):
    # The authenticated kube tunnel binds the exact Pod. Its memory-only leaf
    # is not a production trust root; send only a fabricated, non-credential token.
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.check_hostname = False
    context.verify_mode = ssl.CERT_NONE
    context.minimum_version = ssl.TLSVersion.TLSv1_3
    claims = base64.urlsafe_b64encode(
        b'{"aud":["passive-asn-diagnostic-issuer.fugue.internal"]}').decode().rstrip("=")
    checks = [
        ("GET", "/readyz", None, {}, 200, b"deny-all\n"),
        ("POST", "/v1/diagnostic-certificate", csr,
         {"Content-Type": "application/pkcs10", "Authorization": "Bearer e30." + claims + ".eA"},
         403, b"credential request denied\n"),
    ]
    for method, path, body, headers, code, expected in checks:
        conn = http.client.HTTPSConnection("127.0.0.1", port, timeout=5, context=context)
        try:
            conn.request(method, path, body=body, headers=headers)
            response = conn.getresponse()
            if response.status != code or response.getheader("Cache-Control") != "no-store" or response.read(256) != expected:
                raise ProvisionError("standby issuer did not prove HTTPS readiness and denial")
        finally:
            conn.close()


@contextmanager
def pod_tunnel(cluster, pod):
    if not matches(pod, NAME):
        raise ProvisionError("issuer Pod name is invalid")
    with subprocess.Popen([*cluster.command, "port-forward", "--address=127.0.0.1", "pod/" + pod, ":8443"],
                          stdout=subprocess.PIPE, stderr=subprocess.STDOUT) as tunnel:
        try:
            with selectors.DefaultSelector() as selector:
                selector.register(tunnel.stdout, selectors.EVENT_READ)
                if not selector.select(timeout=15):
                    raise ProvisionError("issuer Pod tunnel did not start")
                line = tunnel.stdout.readline(256)
            match = re.fullmatch(rb"Forwarding from 127\.0\.0\.1:([1-9][0-9]{0,4}) -> 8443\r?\n", line)
            if not match:
                raise ProvisionError("issuer Pod tunnel did not bind the expected endpoint")
            yield int(match[1])
        finally:
            if tunnel.poll() is None:
                tunnel.kill()
            tunnel.wait(timeout=5)


def observe(cluster, component):
    verify_isolation(cluster)
    uid, generation, pods = verify_workload(cluster, component, verify_template=verify_template)
    pod, pod_uid = pods[0]
    csr = subprocess.run(["openssl", "req", "-new", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1",
                          "-nodes", "-subj", "/", "-keyout", "/dev/null", "-outform", "DER"],
                         timeout=10, check=True, capture_output=True).stdout
    if not 1 <= len(csr) <= 1024:
        raise ProvisionError("standby verification CSR is invalid")
    with pod_tunnel(cluster, pod) as port:
        probe(port, csr)
    verify_isolation(cluster)
    if verify_workload(cluster, component, verify_template=verify_template) != (uid, generation, pods):
        raise ProvisionError("standby workload changed during the HTTPS check")
    return {"revision": component["revision"], "image": component["image"], "deploymentUID": uid,
            "generation": generation, "podUID": pod_uid, "readiness": "deny-all", "enrollmentStatus": 403}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("receipt", type=Path)
    parser.add_argument("revision")
    args = parser.parse_args()
    try:
        print(json.dumps(observe(Cluster(), exact_component(json.loads(args.receipt.read_text()), args.revision)),
                         sort_keys=True))
    except ProvisionError as err:
        parser.exit(1, f"standby issuer verification stopped: {err}\n")
    except (KeyError, TypeError, ValueError, OSError, http.client.HTTPException, subprocess.SubprocessError):
        parser.exit(1, "standby issuer verification could not read the exact release or endpoint\n")


if __name__ == "__main__":
    main()
