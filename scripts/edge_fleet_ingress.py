"""Compile the UDP part of an Edge capability release. All output goes through the component writer."""
import copy

from scripts import reconcile_front_probe_transport as transport
from scripts.edge_fleet import (COMPONENT, NODE, GROUP, SLOT, PORTS, container, environment,
                                front, handoff, managed_name, one, release_of, require, worker_on)
from scripts.check_http3_ingress import check_binding, fixed_roots
from scripts.http3_worker_access import verify_access


def owner(pod):
    ref = one((o for o in pod["metadata"]["ownerReferences"] if o.get("controller")), "controller")
    require(ref["kind"] == "DaemonSet", "expected a node-local DaemonSet")
    return ref


def listener_pins(v):
    tcp, worker, service = v["tcp"], v["worker"], v["serving"]["metadata"]
    pins = {"service": service["uid"], "serviceGeneration": service["annotations"][transport.GENERATION],
            "frontUID": handoff.obj_uid(tcp), "frontRevision": v["versions"]["front"]["revision"],
            "frontImage": container(tcp, "edge-front")["image"], "workerUID": handoff.obj_uid(worker),
            "workerController": owner(worker)["uid"], "nodeUID": v["nodeUID"],
            "workerCaddyImage": container(worker, "caddy")["image"]}
    if v["listener"]:
        previous = v["versions"]["http3"]
        pins["listener"] = {"controller": owner(v["listener"])["uid"], "service": handoff.obj_uid(v["udp"]),
                            "pod": handoff.obj_uid(v["listener"]), "source": previous["revision"],
                            "digest": previous["digest"]}
    return pins


def memory_mib(quantity):
    # Reject unsupported quantities instead of inferring capacity from an empty metric.
    import decimal
    import re

    match = re.fullmatch(r"([0-9]+(?:\.[0-9]+)?)(Ki|Mi|Gi|Ti|[kMGT])?", quantity)
    require(match, "unrecognized Kubernetes memory quantity")
    units = {"Ki": 1024, "Mi": 1024**2, "Gi": 1024**3, "Ti": 1024**4,
             "k": 1000, "M": 1000**2, "G": 1000**3, "T": 1000**4, None: 1}
    return int(decimal.Decimal(match[1]) * units[match[2]] / 2**20)


def listener_budget(v):
    capacity = memory_mib(v["inventory"]["status"]["allocatable"]["memory"])
    # The compact profile is the smallest one exercised under QUIC load.
    # Keep existing resource contracts on upgrades. A new listener scales
    # with the node and does not reserve capacity for future traffic.
    limit = min(256, max(64, capacity // 24))
    request = max(24, limit // 8)
    resources = {"requests": {"cpu": "10m", "memory": f"{request}Mi", "ephemeral-storage": "16Mi"},
                 "limits": {"memory": f"{limit}Mi", "ephemeral-storage": "128Mi"}}
    if v["listener"]:
        resources = container(v["listener"], "http3")["resources"]
        limit = memory_mib(resources["limits"]["memory"])
        require(limit >= 64, "insufficient listener budget")
    return resources, str(limit * 7 // 10) + "MiB"


def render_listener(policy, v, previous=None):
    ns, workload, active = v["namespace"], v["workload"], v["active"]
    worker, listener = v["worker"], v["listener"]
    require(bool(listener) == bool(previous), "UDP predecessor must match admission")
    if listener:
        component = listener["metadata"]["labels"][COMPONENT]
        require(owner(listener)["name"] == workload, "listener controller changed")
    else:
        component = "edge-client-http3-" + managed_name(v["inventory"])
    labels = {COMPONENT: component, "app.kubernetes.io/name": "fugue", "app.kubernetes.io/instance": "fugue",
              NODE: v["node"], GROUP: v["group"]}
    selector = {"matchLabels": labels}
    metadata = {"name": workload, "namespace": ns, "labels": labels}
    if listener:
        require(v["udp"]["spec"]["selector"] == labels, "unexpected UDP selector")
    paths = {vol["name"]: vol for vol in worker["spec"]["volumes"]}
    root = "/var/lib/fugue/edge-owned/" + v["group"] + "/"
    certs = paths["caddy-data"]["hostPath"]["path"]
    require(certs in (root + "caddy-data", root + "fixed-" + active["active_slot"] + "-caddy")
            and paths["activation-state"]["hostPath"]["path"] == root + "front"
            and environment(worker, "edge").get("FUGUE_EDGE_CADDY_TLS_MODE") == "shared-only",
            "a managed read-only Worker certificate source is required")
    volumes = [{"name": "activation", "hostPath": {"type": "Directory", "path": root + "front"}},
               {"name": "tls", "hostPath": {"type": "Directory", "path": certs + "/caddy/fugue-loaded-certificates"}},
               {"name": "static", "secret": {"secretName": paths["caddy-static-tls"]["secret"]["secretName"],
                                             "defaultMode": 256, "optional": False}}]
    resources, go_limit = listener_budget(v)
    env = [{"name": "FUGUE_HTTP3_NODE", "valueFrom": {"fieldRef": {"fieldPath": "spec.nodeName"}}},
           {"name": "FUGUE_HTTP3_NODE_IP", "valueFrom": {"fieldRef": {"fieldPath": "status.hostIP"}}},
           {"name": "FUGUE_HTTP3_NAME", "value": policy["probe"]["host"]},
           {"name": "FUGUE_HTTP3_ACTIVATION", "value": front.canonical(active)},
           {"name": "GOMEMLIMIT", "value": go_limit},
           {"name": "FUGUE_HTTP3_AUTHORITIES", "value": "worker"}]
    pins = listener_pins(v)
    mounts = ["/activation", "/tls", "/static"]
    rotating = {}
    if v["binding"]:
        env.append({"name": "FUGUE_HTTP3_WORKER_TRANSPORT", "value": v["binding"]})
        rotating = {slot: worker_on(v["local"], slot) for slot in PORTS}
        pins["fixedWorkers"] = {
            slot: {**release_of(pod, "edge", policy), "controller": owner(pod)["uid"],
                   "uid": handoff.obj_uid(pod), "process": handoff.worker_process(pod)}
            for slot, pod in rotating.items()}
        roots = fixed_roots(active, rotating)
        if roots["a"] != roots["b"]:
            env.append({"name": "FUGUE_HTTP3_CERTIFICATE_LAYOUT", "value": "fixed"})
            volumes.pop(1)
            mounts.pop(1)
            for slot, root_path in roots.items():
                volumes.append({"name": "tls-" + slot, "hostPath": {"type": "DirectoryOrCreate", "path": root_path}})
                mounts.append("/tls/" + slot)
    server = {"name": "http3", "image": "fugue-artifact://" + component, "imagePullPolicy": "IfNotPresent",
              "args": ["serve-http3"], "ports": [{"name": "quic", "containerPort": 8443, "protocol": "UDP"},
                                                {"name": "health", "containerPort": 7834, "protocol": "TCP"}],
              "env": env, "resources": resources,
              "securityContext": {"allowPrivilegeEscalation": False, "capabilities": {"drop": ["ALL"]},
                                  "readOnlyRootFilesystem": True},
              "volumeMounts": [{"name": vol["name"], "mountPath": mount, "readOnly": True}
                               for vol, mount in zip(volumes, mounts)],
              "readinessProbe": {"httpGet": {"path": "/readyz", "port": "health"}, "periodSeconds": 3,
                                 "timeoutSeconds": 2, "failureThreshold": 3},
              "livenessProbe": {"httpGet": {"path": "/livez", "port": "health"}, "periodSeconds": 10,
                                "timeoutSeconds": 3, "failureThreshold": 12}}
    pod = {"automountServiceAccountToken": False, "enableServiceLinks": False,
           "securityContext": {"seccompProfile": {"type": "RuntimeDefault"}},
           "nodeSelector": {"fugue.io/role.edge": "true", "fugue.io/schedulable": "true",
                            "kubernetes.io/hostname": v["node"]},
           "tolerations": [{"effect": "NoSchedule", "key": "fugue.io/dedicated", "operator": "Equal", "value": "edge"},
                           {"effect": "NoSchedule", "key": "fugue.io/tenant", "operator": "Exists"}],
           "terminationGracePeriodSeconds": 600, "containers": [server], "volumes": volumes}
    strategy = {"type": "OnDelete"}
    if previous:
        old = one((i for i in previous["items"] if i["kind"] == "DaemonSet"), "prior listener template")
        old_pod = old["spec"]["template"]["spec"]
        require(old["metadata"]["name"] == workload and old["spec"]["selector"] == selector
                and old_pod["nodeSelector"].get("kubernetes.io/hostname") == v["node"], "listener scope changed")
        pod["nodeSelector"] = old_pod["nodeSelector"]
        strategy = {"type": "RollingUpdate", "rollingUpdate": {"maxUnavailable": 0, "maxSurge": 1}}
    ds = {"apiVersion": "apps/v1", "kind": "DaemonSet", "metadata": metadata,
          "spec": {"selector": selector, "updateStrategy": strategy,
                   "template": {"metadata": {"labels": labels}, "spec": pod}}}
    udp = {"apiVersion": "v1", "kind": "Service", "metadata": metadata,
           "spec": {"type": "ClusterIP", "externalIPs": [v["address"]], "externalTrafficPolicy": "Local",
                    "internalTrafficPolicy": "Local", "selector": labels,
                    "ports": [{"name": "quic", "protocol": "UDP", "port": 443, "targetPort": 8443}]}}
    health = {"apiVersion": "v1", "kind": "Service", "metadata": {**metadata, "name": workload + "-health"},
              "spec": {"type": "ClusterIP", "internalTrafficPolicy": "Local", "selector": labels,
                       "ports": [{"name": "health", "protocol": "TCP", "port": 7834, "targetPort": 7834}]}}
    policies = access(v, metadata, selector, previous, rotating)
    return {"apiVersion": "release.fugue.dev/v2", "kind": "ComponentResourceSet",
            "items": [ds, *policies, udp, health]}, pins


def access(v, metadata, selector, previous, rotating=None):
    scope = {key: v["worker"]["metadata"]["labels"][key] for key in selector["matchLabels"]}
    scope[SLOT] = v["active"]["active_slot"]
    target = {"matchLabels": scope}
    ports = [{"protocol": "TCP", "port": PORTS[scope[SLOT]][1]}]
    egress = {"to": [{"podSelector": target}, {"ipBlock": {"cidr": v["address"] + "/32"}}], "ports": ports}
    quic = {"apiVersion": "networking.k8s.io/v1", "kind": "NetworkPolicy", "metadata": metadata,
            "spec": {"podSelector": selector, "policyTypes": ["Ingress", "Egress"],
                     "ingress": [{"ports": [{"protocol": "UDP", "port": 8443}, {"protocol": "TCP", "port": 7834}]}],
                     "egress": [egress]}}
    worker = {"apiVersion": quic["apiVersion"], "kind": "NetworkPolicy",
              "metadata": {**metadata, "name": metadata["name"] + "-worker"},
              "spec": {"podSelector": target, "policyTypes": ["Ingress"],
                       "ingress": [{"from": [{"podSelector": selector}], "ports": ports}]}}
    if rotating:
        # The immutable Worker release supplies ingress. Egress remains
        # restricted to the two physical HTTPS host ports on this node.
        rules = []
        for slot, member in rotating.items():
            labels = {k: member["metadata"]["labels"][k] for k in (*selector["matchLabels"], SLOT)}
            rules.append({"to": [{"podSelector": {"matchLabels": labels}}, {"ipBlock": {"cidr": v["address"] + "/32"}}],
                          "ports": [{"protocol": "TCP", "port": PORTS[slot][1]}]})
        quic["spec"]["egress"] = rules
    if not previous:
        return [quic, worker]
    # Preserve all ingress grants in the immutable predecessor, in particular
    # TCP Front, Guardian, diagnostics and any still draining Worker.
    old = [copy.deepcopy(p) for p in previous["items"] if p["kind"] == "NetworkPolicy"]
    listener = one((p for p in old if p["metadata"]["name"] == metadata["name"]), "listener policy")
    require(listener["spec"]["podSelector"] == selector, "listener policy scope changed")
    listener["spec"]["egress"] = quic["spec"]["egress"]
    return old


def preflight(v, manifest, pins, services, pods, endpoints, policies):
    entries = manifest["items"]
    check_binding(entries, pins, v["inventory"], services, pods, endpoints, v["namespace"], v["workload"])
    proposed = [i for i in entries if i["kind"] == "NetworkPolicy"]
    verify_access(policies, proposed, v["worker"]["metadata"]["labels"], v["tcp"]["metadata"]["labels"],
                  PORTS[v["active"]["active_slot"]])
