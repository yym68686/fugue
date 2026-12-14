"""Read-only bootstrap guard for an additional UDP ingress on a live TCP address."""
import json
import subprocess
import sys
from pathlib import Path


def require(condition, message):
    if not condition:
        raise ValueError(message)


def one(items, what):
    matches = list(items)
    require(len(matches) == 1, f"expected one {what}, found {len(matches)}")
    return matches[0]


def kubectl(*args):
    return json.loads(subprocess.check_output(["kubectl", *args], timeout=30))


def check_port(services, address):
    for item in services:
        spec = item["spec"]
        ips = list(spec.get("externalIPs", [])) + [spec.get("loadBalancerIP"), spec.get("clusterIP")]
        ips.extend(e.get("ip") for e in item.get("status", {}).get("loadBalancer", {}).get("ingress", []))
        for p in spec.get("ports", []):
            if p.get("protocol") != "UDP":
                continue
            require(p.get("nodePort") != 443 and (address not in ips or p["port"] != 443),
                    "a Service already owns the UDP address")


def check_pod(pods, uid, node, namespace, revision):
    pod = one((p for p in pods if p["metadata"]["uid"] == uid), "pinned Pod")
    metadata = pod["metadata"]
    require(metadata["namespace"] == namespace and pod["spec"]["nodeName"] == node
            and not metadata.get("deletionTimestamp")
            and metadata["annotations"]["fugue.pro/oci-revision"] == revision
            and any(c["type"] == "Ready" and c["status"] == "True" for c in pod["status"]["conditions"]),
            "the pinned Pod is no longer serving this revision on this node")
    return pod


def check_binding(resources, pins, node, services, pods, endpoints, namespace, workload):
    ds = one((r for r in resources if r["kind"] == "DaemonSet"), "HTTP/3 DaemonSet")
    service = one((r for r in resources if r["kind"] == "Service"), "HTTP/3 Service")
    pod = ds["spec"]["template"]["spec"]
    listener = one(pod["containers"], "HTTP/3 listener")
    env = {e["name"]: e.get("value") for e in listener["env"]}
    activation = json.loads(env["FUGUE_HTTP3_ACTIVATION"])
    name = pod["nodeSelector"]["kubernetes.io/hostname"]
    udp = service["spec"]
    address = one(udp["externalIPs"], "external IP")
    require(ds["metadata"]["name"] == workload and ds["spec"]["updateStrategy"]["type"] == "OnDelete"
            and all(r["metadata"]["namespace"] == namespace for r in resources)
            and listener["args"] == ["serve-http3"] and not pod.get("hostNetwork")
            and pod["automountServiceAccountToken"] is False
            and all(m["readOnly"] for m in listener["volumeMounts"])
            and udp["selector"] == ds["spec"]["selector"]["matchLabels"]
            and udp["externalTrafficPolicy"] == "Local" and udp["internalTrafficPolicy"] == "Local"
            and udp["type"] == "ClusterIP" and not udp.get("publishNotReadyAddresses")
            and udp["ports"] == [{"name": "quic", "protocol": "UDP", "port": 443, "targetPort": 8443}],
            "expected an independent, readiness-gated UDP-only listener")
    require(node["metadata"]["uid"] == pins["nodeUID"] and node["metadata"]["name"] == name
            and any(a["address"] == address for a in node["status"]["addresses"]), "node address changed")
    check_port(services, address)
    for p in pods:
        if p["status"]["phase"] in ("Succeeded", "Failed"):
            continue
        for container in p["spec"]["containers"]:
            for port in container.get("ports", []):
                if port.get("protocol") == "UDP":
                    require(port.get("hostPort") != 443 and not (
                        p["spec"].get("hostNetwork") and port["containerPort"] == 443), "UDP host port in use")
        if p["metadata"]["namespace"] == namespace:
            require(not all(p["metadata"].get("labels", {}).get(k) == v for k, v in udp["selector"].items()),
                    "bootstrap selector already matches an existing Pod")
    tcp = one((s for s in services if s["metadata"]["uid"] == pins["service"]), "pinned TCP Service")
    require(tcp["metadata"]["namespace"] == namespace and not tcp["metadata"].get("deletionTimestamp")
            and tcp["metadata"]["annotations"]["transport.fugue.dev/generation"] == pins["serviceGeneration"]
            and tcp["spec"]["externalIPs"] == [address] and tcp["spec"]["externalTrafficPolicy"] == "Local"
            and any(p["port"] == 443 and p["protocol"] == "TCP" for p in tcp["spec"]["ports"]),
            "TCP Service binding changed")
    front = check_pod(pods, pins["frontUID"], name, namespace, pins["frontRevision"])
    require(all(front["metadata"]["labels"].get(k) == v for k, v in tcp["spec"]["selector"].items())
            and any(c["name"] == "edge-front" and c["image"] == pins["frontImage"] for c in front["spec"]["containers"]),
            "Front selection or image changed")
    selected = [e for s in endpoints if s["metadata"]["labels"].get("kubernetes.io/service-name") == tcp["metadata"]["name"]
                and any(ref["uid"] == pins["service"] for ref in s["metadata"].get("ownerReferences", []))
                for e in s.get("endpoints", []) if e["conditions"].get("ready")]
    require(one(selected, "ready TCP endpoint")["targetRef"]["uid"] == pins["frontUID"], "TCP endpoint changed")
    worker = check_pod(pods, pins["workerUID"], name, namespace, activation["worker_source_commit"])
    require(any(o["uid"] == pins["workerController"] and o.get("controller") for o in worker["metadata"]["ownerReferences"])
            and all(c["image"].endswith("@"+activation["worker_image_digest"]) for c in worker["spec"]["containers"])
            and worker["metadata"]["labels"]["fugue.io/edge-slot"] == activation["active_slot"]
            and worker["metadata"]["labels"]["fugue.io/edge-group-id"] == activation["edge_group_id"]
            and worker["status"]["hostIP"] == address, "Worker release no longer matches activation")
    paths = {v["name"]: v["hostPath"]["path"] for v in worker["spec"]["volumes"] if "hostPath" in v}
    expected = {"activation": paths["activation-state"],
                "tls": paths["caddy-data"] + "/caddy/fugue-loaded-certificates/" + env["FUGUE_HTTP3_NAME"]}
    require({v["name"]: v["hostPath"]["path"] for v in pod["volumes"]} == expected, "unexpected host mounts")
    return front["metadata"]["name"], activation


def main(directory, namespace, workload):
    root = Path(directory)
    pins = json.loads((root / "ingress.json").read_text())
    resources = json.loads((root / "resources.json").read_text())["items"]
    ds = one((r for r in resources if r["kind"] == "DaemonSet"), "HTTP/3 DaemonSet")
    name = ds["spec"]["template"]["spec"]["nodeSelector"]["kubernetes.io/hostname"]
    node = kubectl("get", "node", name, "-o", "json")
    services = kubectl("get", "services", "-A", "-o", "json")["items"]
    pods = kubectl("get", "pods", "-A", "--field-selector", "spec.nodeName="+name, "-o", "json")["items"]
    endpoints = kubectl("get", "endpointslices", "-n", namespace, "-o", "json")["items"]
    front, activation = check_binding(resources, pins, node, services, pods, endpoints, namespace, workload)
    live = kubectl("-n", namespace, "exec", front, "-c", "edge-front", "--", "cat", "/var/lib/fugue-edge-front/activation.json")
    require(live == activation, "active Worker changed since the ingress was declared")
    print(f"HTTP/3 bootstrap verified on {name}, activation generation {live['generation']}")


if __name__ == "__main__":
    main(*sys.argv[1:])
