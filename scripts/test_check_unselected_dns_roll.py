from copy import deepcopy
import json
import unittest
from unittest.mock import patch

from scripts import check_unselected_dns_roll as guard


NS = "test-system"
DNS = "dns-standby"
DS_UID, POD_UID, NS_UID, CLUSTER_UID = (f"10000000-1000-1000-1000-{i:012d}" for i in range(4))
IMAGE = "registry.example/dns@sha256:" + "d" * 64
CONFIG = {"schema": "fugue.unselected-dns-roll/v1", "namespace": NS, "namespaceUID": NS_UID, "clusterUID": CLUSTER_UID, "workload": DNS, "workloadUID": DS_UID, "generation": 4, "image": IMAGE, "podUID": POD_UID}


def inventory():
    labels = {"app": "dns", "slot": "standby"}
    container = {"name": "dns", "image": IMAGE, "ports": [{"containerPort": 53, "protocol": "UDP"}]}
    spec = {"containers": [container]}
    ds = {"metadata": {"name": DNS, "namespace": NS, "uid": DS_UID, "generation": 4}, "status": {"observedGeneration": 4, "desiredNumberScheduled": 1, "numberReady": 1, "updatedNumberScheduled": 1}, "spec": {"selector": {"matchLabels": labels}, "template": {"metadata": {"labels": dict(labels)}, "spec": deepcopy(spec)}}}
    pod = {"metadata": {"name": DNS + "-test", "namespace": NS, "uid": POD_UID, "labels": dict(labels), "ownerReferences": [{"apiVersion": "apps/v1", "kind": "DaemonSet", "name": DNS, "uid": DS_UID, "controller": True}]},
           "spec": spec, "status": {"phase": "Running", "podIP": "192.0.2.8", "containerStatuses": [{"name": "dns", "imageID": IMAGE, "ready": True, "containerID": "runtime://dns", "restartCount": 0}]}}
    return (ds, [pod], [{"spec": {"selector": {"slot": "serving"}}}], [{"addressType": "IPv4", "endpoints": [{"addresses": ["192.0.2.7"]}]}, {"addressType": "IPv4", "endpoints": None}, {"addressType": "FQDN", "endpoints": [{"addresses": ["dns.example.test"]}]}])


class UnselectedDNSRollTest(unittest.TestCase):
    def test_large_unrelated_pods_do_not_mask_a_standby_or_a_second_matching_pod(self):
        ds, pods, services, slices = inventory()
        other = {"metadata": {"labels": {"app": "other"}}, "spec": {"payload": "x" * (64 << 10)}}
        all_pods = json.dumps({"items": [other] * 129 + pods})
        self.assertGreater(len(all_pods), 8 << 20)
        reads = []

        def kubectl(command, **kwargs):
            verb, kind, *args = command[2:]
            self.assertEqual(verb, "get")
            if kind == "namespace":
                return json.dumps({"metadata": {"uid": NS_UID if args[0] == NS else CLUSTER_UID}})
            if kind == "daemonset":
                return json.dumps(ds)
            reads.append((kind, args))
            if kind == "pods" and "-l" not in args:
                return all_pods
            return json.dumps({"items": {"pods": pods, "services": services, "endpointslices": slices}[kind]})

        with patch.object(guard.subprocess, "check_output", side_effect=kubectl):
            with self.assertRaisesRegex(ValueError, "exceeds size bound"):
                guard.kubectl("get", "pods", "-n", NS, "-o", "json")
            reads.clear()
            self.assertEqual(guard.observe(CONFIG)["podUID"], POD_UID)
            self.assertEqual(reads, [
                ("pods", ["-n", NS, "-l", "app=dns,slot=standby", "-o", "json"]),
                ("services", ["-n", NS, "-o", "json"]),
                ("endpointslices", ["-A", "-o", "json"]),
            ] * 2)
            pods.append(deepcopy(pods[0]))
            pods[-1]["metadata"]["uid"] = NS_UID
            with self.assertRaisesRegex(ValueError, "one exact Pod"):
                guard.observe(CONFIG)

    def test_incomplete_inventory_never_proves_absence_of_traffic(self):
        ds, pods, services, slices = inventory()

        def read(verb, kind, *args):
            if kind == "namespace":
                return {"metadata": {"uid": NS_UID if args[0] == NS else CLUSTER_UID}}
            if kind == "daemonset":
                return ds
            return {"items": {"pods": pods, "services": services, "endpointslices": slices}[kind],
                    "metadata": {"continue": "more" if kind == partial else ""}}

        for partial in ("pods", "services", "endpointslices"):
            with self.subTest(kind=partial), self.assertRaisesRegex(ValueError, "incomplete"):
                guard.observe(CONFIG, read=read)

    def test_diagnostic_sidecar_requires_an_explicit_pin_without_listener(self):
        helper = "registry.example/renewer@sha256:" + "e" * 64
        ds, pods, services, slices = inventory()
        for spec in (ds["spec"]["template"]["spec"], pods[0]["spec"]):
            spec["containers"].append({"name": "diagnostic-renewer", "image": helper})
        pods[0]["status"]["containerStatuses"].append({"name": "diagnostic-renewer", "imageID": helper, "ready": True, "containerID": "runtime://renewer", "restartCount": 0})
        with self.assertRaisesRegex(ValueError, "exact running predecessor"):
            guard.verify(CONFIG, ds, pods, services, slices)
        configured = guard.load({**CONFIG, "diagnosticRenewerImage": helper})
        proof = guard.verify(configured, ds, pods, services, slices, diagnostic_renewer_image=configured["diagnosticRenewerImage"])
        self.assertEqual(proof["renewerContainerID"], "runtime://renewer")
        with self.assertRaises(ValueError):
            guard.load({**CONFIG, "diagnosticRenewerImage": "registry.example/renewer:latest"})
        pods[0]["spec"]["containers"][1]["ports"] = [{"containerPort": 1234}]
        with self.assertRaisesRegex(ValueError, "independent public listener"):
            guard.verify(CONFIG, ds, pods, services, slices, diagnostic_renewer_image=helper)
        pods[0]["spec"]["containers"][1].pop("ports")
        pods[0]["status"]["containerStatuses"][1]["imageID"] = IMAGE
        with self.assertRaisesRegex(ValueError, "exact running predecessor"):
            guard.verify(CONFIG, ds, pods, services, slices, diagnostic_renewer_image=helper)

    def test_only_a_settled_unselected_workload_is_admitted(self):
        result = guard.verify(guard.load(CONFIG), *inventory())
        self.assertEqual(result["podUID"], POD_UID)
        for change in ("selector", "endpoint", "address", "secondaryAddress", "hostPort", "hostNetwork", "image", "pod", "generation"):
            ds, pods, services, slices = inventory()
            if change == "selector":
                services[0]["spec"]["selector"] = {"app": "dns"}
            elif change == "endpoint":
                slices[0]["endpoints"][0]["targetRef"] = {"uid": POD_UID}
            elif change == "address":
                slices[0]["endpoints"][0]["addresses"] = ["192.0.2.8"]
            elif change == "secondaryAddress":
                pods[0]["status"]["podIPs"] = [{"ip": "192.0.2.8"}, {"ip": "2001:db8::8"}]
                slices.append({"addressType": "IPv6", "endpoints": [{"addresses": ["2001:0db8::8"]}]})
            elif change == "hostPort":
                pods[0]["spec"]["containers"][0]["ports"][0]["hostPort"] = 53
            elif change == "hostNetwork":
                ds["spec"]["template"]["spec"]["hostNetwork"] = True
            elif change == "image":
                pods[0]["status"]["containerStatuses"][0]["imageID"] = "other"
            elif change == "pod":
                pods[0]["metadata"]["uid"] = NS_UID
            else:
                ds["status"]["observedGeneration"] -= 1
            with self.subTest(change=change), self.assertRaises(ValueError):
                guard.verify(CONFIG, ds, pods, services, slices)

    def test_observation_refuses_a_new_process(self):
        ds, pods, services, slices = inventory()
        pod_reads = 0

        def read(verb, kind, *args):
            nonlocal pod_reads
            self.assertEqual(verb, "get")
            if kind == "namespace":
                return {"metadata": {"uid": NS_UID if args[0] == NS else CLUSTER_UID}}
            if kind == "daemonset":
                return ds
            if kind == "pods":
                pod_reads += 1
                out = deepcopy(pods)
                out[0]["status"]["containerStatuses"][0]["restartCount"] = pod_reads
                return {"items": out}
            return {"items": services if kind == "services" else slices}

        with self.assertRaisesRegex(ValueError, "changed while"):
            guard.observe(CONFIG, read=read)
