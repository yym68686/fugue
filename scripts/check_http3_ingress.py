"""Verify the TCP path and the exact UDP predecessor before a listener rollout."""
import json
import re
import subprocess
import sys
from pathlib import Path

from scripts import observe_front_candidate as observation
from scripts import replace_idle_worker_slot as idle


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


def check_pod(pods, uid, node, namespace, revision, *, require_ready=True):
    pod = one((p for p in pods if p["metadata"]["uid"] == uid), "pinned Pod")
    metadata = pod["metadata"]
    require(metadata["namespace"] == namespace and pod["spec"]["nodeName"] == node
            and not metadata.get("deletionTimestamp")
            and metadata["annotations"]["fugue.pro/oci-revision"] == revision
            and (not require_ready or any(c["type"] == "Ready" and c["status"] == "True"
                                          for c in pod["status"]["conditions"])),
            "the pinned Pod is no longer serving this revision on this node")
    return pod


def fixed_roots(activation, workers):
    group = activation["edge_group_id"]
    require(re.fullmatch("[a-z0-9][-a-z0-9]*", group) and set(workers) == {"a", "b"},
            "expected both physical Worker slots")
    base = "/var/lib/fugue/edge-owned/" + group + "/"
    roots = {}
    secrets = set()
    for slot, worker in workers.items():
        meta, spec = worker["metadata"], worker["spec"]
        labels = meta["labels"]
        volumes = {v["name"]: v for v in spec["volumes"]}
        edge = one((c for c in spec["containers"] if c["name"] == "edge"), "slot process")
        mode = one((e.get("value") for e in edge["env"] if e["name"] == "FUGUE_EDGE_CADDY_TLS_MODE"), "slot TLS mode")
        path = volumes["caddy-data"]["hostPath"]["path"]
        require(labels["fugue.io/edge-slot"] == slot and labels["fugue.io/edge-group-id"] == group
                and labels["fugue.io/edge-node"] == spec["nodeName"] and idle.owns_fixed_ports(spec, slot)
                and mode == "shared-only" and volumes["activation-state"]["hostPath"]["path"] == base + "front"
                and path in (base + "fixed-" + slot + "-caddy", base + "caddy-data"),
                "invalid fixed slot certificate source")
        secrets.add(volumes["caddy-static-tls"]["secret"]["secretName"])
        roots[slot] = path + "/caddy/fugue-loaded-certificates"
    require(len(secrets) == 1 and len({p["spec"]["nodeName"] for p in workers.values()}) == 1,
            "fixed slots must share the node and static certificate")
    return roots


def check_worker(worker, activation, pins, listener, pod, *, workers=None):
    containers = {c["name"]: c for c in worker["spec"]["containers"]}
    require(set(containers) == {"edge", "caddy"}, "unexpected Worker containers")
    edge, caddy = containers["edge"], containers["caddy"]
    digest = activation["worker_image_digest"]
    require(edge["image"].endswith("@" + digest), "Worker executable changed")
    # Some Workers use the upstream Caddy image. Pin both artifacts independently.
    expected_caddy = pins.get("workerCaddyImage", edge["image"])
    require(re.fullmatch(r"[^@]+@sha256:[a-f0-9]{64}", expected_caddy)
            and caddy["image"] == expected_caddy, "Worker Caddy release changed")
    tls_port = {"a": 18443, "b": 28443}[activation["active_slot"]]
    require(any(p.get("hostPort") == tls_port and p["containerPort"] == tls_port
                and p.get("protocol", "TCP") == "TCP" for p in caddy["ports"]), "not a fixed HTTPS Worker")
    paths = {v["name"]: v for v in worker["spec"]["volumes"]}
    cert_path = paths["caddy-data"]["hostPath"]["path"] + "/caddy/fugue-loaded-certificates"
    env = {e["name"]: e.get("value") for e in listener["env"]}
    mounts = {"activation": "/activation", "tls": "/tls"}
    expected = {"activation": paths["activation-state"]["hostPath"]["path"]}
    volumes = {v["name"]: v for v in pod["volumes"]}
    if env.get("FUGUE_HTTP3_AUTHORITIES") == "worker":
        mode = one((e.get("value") for e in edge["env"] if e["name"] == "FUGUE_EDGE_CADDY_TLS_MODE"), "Worker TLS mode")
        require(mode == "shared-only", "HTTP/3 requires a read-only certificate consumer")
        mounts["static"] = "/static"
        secret = paths["caddy-static-tls"]["secret"]["secretName"]
        require(volumes["static"] == {"name": "static", "secret": {
            "secretName": secret, "defaultMode": 256, "optional": False}}, "unexpected shared certificate")
    else:
        require("FUGUE_HTTP3_AUTHORITIES" not in env, "unknown HTTP/3 authority policy")
        cert_path += "/" + env["FUGUE_HTTP3_NAME"]
    layout = env.get("FUGUE_HTTP3_CERTIFICATE_LAYOUT")
    if layout is not None:
        require(layout == "fixed" and env.get("FUGUE_HTTP3_AUTHORITIES") == "worker"
                and env.get("FUGUE_HTTP3_WORKER_TRANSPORT") and workers, "invalid certificate layout")
        roots = fixed_roots(activation, workers)
        require(roots["a"] != roots["b"], "shared certificates require the shared mount")
        del mounts["tls"]
        for slot, root in roots.items():
            mounts["tls-" + slot] = "/tls/" + slot
            expected["tls-" + slot] = root
    else:
        expected["tls"] = cert_path
        if workers:
            require(len(set(fixed_roots(activation, workers).values())) == 1,
                    "slot-private certificates need both read-only roots")
    require(len(listener["volumeMounts"]) == len(mounts)
            and set(volumes) == set(mounts) and len(volumes) == len(pod["volumes"])
            and {v["name"]: v["mountPath"] for v in listener["volumeMounts"]} == mounts
            and all(v.get("readOnly") and not ({"subPath", "subPathExpr"} & v.keys()) for v in listener["volumeMounts"])
            and all(volumes[name] == {"name": name, "hostPath": {"path": path,
                     "type": "DirectoryOrCreate" if name.startswith("tls-") else "Directory"}}
                    for name, path in expected.items()), "unexpected certificate or activation mounts")


def service_endpoint(service, endpoints, uid, *, require_ready=True):
    meta = service["metadata"]
    selected = [e for s in endpoints if s["metadata"]["labels"].get("kubernetes.io/service-name") == meta["name"]
                and any(ref["uid"] == meta["uid"] for ref in s["metadata"].get("ownerReferences", []))
                for e in s.get("endpoints", [])]
    endpoint = one(selected, "endpoint for " + meta["name"])
    require(endpoint["targetRef"]["uid"] == uid and not endpoint["conditions"].get("terminating")
            and (not require_ready or endpoint["conditions"].get("ready") is True), "Service endpoint changed")


def check_listener(prior, service, services, pods, endpoints, node, namespace, workload):
    udp = service["spec"]
    address = one(udp["externalIPs"], "external IP")
    matches = [p for p in pods if p["metadata"]["namespace"] == namespace
               and p["status"]["phase"] not in ("Succeeded", "Failed")
               and all(p["metadata"].get("labels", {}).get(k) == v for k, v in udp["selector"].items())]
    if not prior:
        require(not matches, "bootstrap selector already matches an existing Pod")
        check_port(services, address)
        return
    live = one((s for s in services if s["metadata"]["uid"] == prior["service"]), "pinned UDP Service")
    require(live["metadata"]["namespace"] == namespace and live["metadata"]["name"] == service["metadata"]["name"]
            and not live["metadata"].get("deletionTimestamp")
            and all(live["spec"].get(k) == v for k, v in udp.items())
            and not live["spec"].get("publishNotReadyAddresses"), "UDP Service binding changed")
    check_port([s for s in services if s is not live], address)
    p = one(matches, "HTTP/3 listener")
    check_pod([p], prior["pod"], node, namespace, prior["source"])
    owner = one((o for o in p["metadata"]["ownerReferences"] if o.get("controller")), "listener controller")
    require(owner["kind"] == "DaemonSet" and owner["name"] == workload and owner["uid"] == prior["controller"]
            and one(p["spec"]["containers"], "listener process")["image"].endswith("@" + prior["digest"]),
            "UDP listener ownership or image changed")
    service_endpoint(live, endpoints, prior["pod"])


def allows_front(policy, front_labels, ports):
    allowed = set()
    for rule in policy.get("ingress", []):
        for peer in rule.get("from", []):
            labels = peer.get("podSelector", {}).get("matchLabels", {})
            if labels.get("app.kubernetes.io/component") and peer == {"podSelector": {"matchLabels": labels}} and all(
                    front_labels.get(k) == v for k, v in labels.items()):
                allowed.update(p["port"] for p in rule.get("ports", []) if p.get("protocol", "TCP") == "TCP")
    return set(ports) <= allowed


def check_repair(previous, live, desired, pin, front_labels, ports):
    meta = live["metadata"]
    require(meta["uid"] == pin["policyUID"] and meta["generation"] == pin["generation"]
            and not meta.get("deletionTimestamp") and live["spec"] == previous,
            "Worker ingress predecessor changed")
    require(desired == {**previous, "ingress": desired["ingress"]}
            and desired["ingress"][:len(previous["ingress"])] == previous["ingress"]
            and not allows_front(previous, front_labels, ports) and allows_front(desired, front_labels, ports),
            "recovery must preserve existing access and restore both Front ports")


def listener_service(resources, workload):
    services = [r for r in resources if r["kind"] == "Service"]
    udp = one((r for r in services if r["metadata"]["name"] == workload), "HTTP/3 Service")
    if len(services) > 1:
        health = one((r for r in services if r is not udp), "internal HTTP/3 readiness Service")
        require(health["metadata"]["name"] == workload + "-health" and health["spec"] == {
            "type": "ClusterIP", "internalTrafficPolicy": "Local", "selector": udp["spec"]["selector"],
            "ports": [{"name": "health", "protocol": "TCP", "port": 7834, "targetPort": 7834}]},
            "readiness must select only local ready listeners without a public address")
    return udp


def check_binding(resources, pins, node, services, pods, endpoints, namespace, workload):
    ds = one((r for r in resources if r["kind"] == "DaemonSet"), "HTTP/3 DaemonSet")
    service = listener_service(resources, workload)
    pod = ds["spec"]["template"]["spec"]
    listener = one(pod["containers"], "HTTP/3 listener")
    env = {e["name"]: e.get("value") for e in listener["env"]}
    activation = json.loads(env["FUGUE_HTTP3_ACTIVATION"])
    name = pod["nodeSelector"]["kubernetes.io/hostname"]
    udp = service["spec"]
    address = one(udp["externalIPs"], "external IP")
    prior = pins.get("listener")
    repair = pins.get("restoreFrontAccess")
    strategy = ds["spec"]["updateStrategy"]
    if prior:
        require(strategy == {"type": "RollingUpdate", "rollingUpdate": {"maxUnavailable": 0, "maxSurge": 1}},
                "HTTP/3 update requires a ready replacement before draining")
    else:
        require(not repair and strategy["type"] == "OnDelete", "invalid HTTP/3 bootstrap")
    require(ds["metadata"]["name"] == workload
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
    check_listener(prior, service, services, pods, endpoints, name, namespace, workload)
    for p in pods:
        if p["status"]["phase"] in ("Succeeded", "Failed"):
            continue
        for container in p["spec"]["containers"]:
            for port in container.get("ports", []):
                if port.get("protocol") == "UDP":
                    require(port.get("hostPort") != 443 and not (
                        p["spec"].get("hostNetwork") and port["containerPort"] == 443), "UDP host port in use")
    tcp = one((s for s in services if s["metadata"]["uid"] == pins["service"]), "pinned TCP Service")
    require(tcp["metadata"]["namespace"] == namespace and not tcp["metadata"].get("deletionTimestamp")
            and tcp["metadata"]["annotations"]["transport.fugue.dev/generation"] == pins["serviceGeneration"]
            and tcp["spec"]["externalIPs"] == [address] and tcp["spec"]["externalTrafficPolicy"] == "Local"
            and any(p["port"] == 443 and p["protocol"] == "TCP" for p in tcp["spec"]["ports"]),
            "TCP Service binding changed")
    front = check_pod(pods, pins["frontUID"], name, namespace, pins["frontRevision"], require_ready=not repair)
    require(all(front["metadata"]["labels"].get(k) == v for k, v in tcp["spec"]["selector"].items())
            and any(c["name"] == "edge-front" and c["image"] == pins["frontImage"] for c in front["spec"]["containers"]),
            "Front selection or image changed")
    service_endpoint(tcp, endpoints, pins["frontUID"], require_ready=not repair)
    if "FUGUE_HTTP3_WORKER_TRANSPORT" in env:
        transport = one((e["value"] for c in front["spec"]["containers"] if c["name"] == "edge-front"
                         for e in c["env"] if e["name"] == "FUGUE_EDGE_FRONT_WORKER_TRANSPORT"), "Front transport")
        require(env["FUGUE_HTTP3_WORKER_TRANSPORT"] == transport
                and json.loads(transport)["schema"] == "fugue.worker-transport-fixed/v2",
                "HTTP/3 rotation must use the selected Front's exact fixed transport")
    worker = check_pod(pods, pins["workerUID"], name, namespace, activation["worker_source_commit"])
    require(any(o["uid"] == pins["workerController"] and o.get("controller") for o in worker["metadata"]["ownerReferences"])
            and worker["metadata"]["labels"]["fugue.io/edge-slot"] == activation["active_slot"]
            and worker["metadata"]["labels"]["fugue.io/edge-group-id"] == activation["edge_group_id"]
            and worker["status"]["hostIP"] == address, "Worker release no longer matches activation")
    slots = None
    if "fixedWorkers" in pins:
        require("FUGUE_HTTP3_WORKER_TRANSPORT" in env and set(pins["fixedWorkers"]) == {"a", "b"},
                "incomplete fixed Worker binding")
        slots = {}
        for slot, proof in pins["fixedWorkers"].items():
            member = check_pod(pods, proof["uid"], name, namespace, proof["revision"])
            owner = one((o for o in member["metadata"]["ownerReferences"] if o.get("controller")), "fixed Worker controller")
            require(owner["kind"] == "DaemonSet" and owner["uid"] == proof["controller"]
                    and idle.handoff.worker_process(member) == proof["process"], "fixed Worker process changed")
            idle.handoff.pin_image(member, "edge", proof["revision"], proof["digest"])
            slots[slot] = member
        require(slots[activation["active_slot"]] == worker, "fixed Worker selection changed")
    check_worker(worker, activation, pins, listener, pod, workers=slots)
    if repair:
        require(front["status"]["phase"] == "Running", "Front process not running")
        policy = one((r for r in resources if r["kind"] == "NetworkPolicy"
                      and r["metadata"]["name"] == workload + "-worker"), "Worker ingress policy")
        old = json.loads(subprocess.check_output(["git", "show",
            prior["source"] + ":deploy/releases/" + ds["metadata"]["labels"]["app.kubernetes.io/component"] + "/resources.json"]))
        previous = one((r for r in old["items"] if r["kind"] == "NetworkPolicy"
                        and r["metadata"]["name"] == policy["metadata"]["name"]), "original Worker policy")
        live = kubectl("get", "networkpolicy", policy["metadata"]["name"], "-n", namespace, "-o", "json")
        ports = [p["hostPort"] for c in worker["spec"]["containers"] if c["name"] == "caddy" for p in c["ports"]]
        require(len(ports) == 2, "expected both Worker ports")
        check_repair(previous["spec"], live, policy["spec"], repair, front["metadata"]["labels"], ports)
        state = kubectl("get", "--raw", f"/api/v1/namespaces/{namespace}/pods/{front['metadata']['name']}:7831/proxy/healthz")
        require(state.get("status") == "ok" and state.get("activation_generation") == activation["generation"]
                and state.get("worker_image_digest") == activation["worker_image_digest"]
                and state.get("worker_source_commit") == activation["worker_source_commit"]
                and state.get("https_target") == f"{address}:{max(ports)}", "Front lost its Worker selection")
    return front["metadata"]["name"], activation


def verify_activation(namespace, front, activation, repairing):
    path = "/var/lib/fugue-edge-front/activation.json"
    live = observation.read("-n", namespace, "exec", front, "-c", "edge-front", "--", "cat", path,
                            activation_exec=True)
    require(live == activation, "active Worker changed since the ingress was declared")
    if not repairing:
        observation.require_activation_ready({"namespace": namespace, "group": activation["edge_group_id"]},
                                             {"metadata": {"name": front}}, live)


def listener_sessions(raw):
    values = {}
    for name in ("connections", "requests_active"):
        matches = re.findall(r"^fugue_http3_" + name + r" ([0-9]+)$", raw, re.MULTILINE)
        values[name] = int(one(matches, "UDP " + name + " gauge"))
    return values


def check_idle(namespace, listener):
    uri = f"/api/v1/namespaces/{namespace}/pods/{listener['metadata']['name']}:7834/proxy/metrics"
    sessions = listener_sessions(observation.read_text("get", "--raw", uri))
    require(not any(sessions.values()), "listener is still serving QUIC traffic")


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
    verify_activation(namespace, front, activation, bool(pins.get("restoreFrontAccess")))
    if pins.get("listener"):
        check_idle(namespace, one((p for p in pods if p["metadata"]["uid"] == pins["listener"]["pod"]), "current listener"))
    print(f"HTTP/3 binding verified on {name}, activation generation {activation['generation']}")


if __name__ == "__main__":
    main(*sys.argv[1:])
