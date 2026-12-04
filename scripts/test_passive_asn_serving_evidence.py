from copy import deepcopy
import json
from unittest import TestCase
from unittest.mock import Mock

from scripts import passive_asn_serving_evidence as evidence
from scripts.provision_observation_worker_database import ProvisionError


def uid(number):
    return f"80000000-1000-1000-1000-{number:012d}"


class ServingEvidenceTest(TestCase):
    def setUp(self):
        ns = "fixture-zone"
        self.provision = Mock(config={"namespace": ns})
        self.targets = [evidence.Target("front", "front-transport", uid(1), uid(2), "front-node"),
                        evidence.Target("dns", "dns-transport", uid(3), uid(4), "2-dns-node.example")]
        self.objects, self.slices = {}, {}

        def obj(name, uuid, **meta):
            return {"metadata": {"name": name, "namespace": ns, "uid": uuid, "resourceVersion": "4", **meta}}

        for index, target in enumerate(self.targets):
            pod_uid, slice_uid = uid(5 + index * 2), uid(6 + index * 2)
            pod_name = target.role + "-pod"
            address = f"192.0.2.{index + 1}"
            labels = {"slot": target.role + "-selected"}
            self.objects["service", target.service] = {
                **obj(target.service, target.service_uid), "spec": {"selector": labels}}
            self.objects["pod", pod_name] = {
                **obj(pod_name, pod_uid, labels=labels, ownerReferences=[
                    {"kind": "DaemonSet", "uid": target.workload_uid, "controller": True}]),
                "spec": {"nodeName": target.node},
                "status": {"podIP": address, "phase": "Running", "conditions": [{"type": "Ready", "status": "True"}]},
            }
            self.slices[target.service] = {"items": [{
                **obj(target.service + "-slice", slice_uid, labels={"kubernetes.io/service-name": target.service},
                      ownerReferences=[{"kind": "Service", "uid": target.service_uid, "controller": True}]),
                "addressType": "IPv4",
                "endpoints": [{"nodeName": target.node, "targetRef": {"kind": "Pod", "namespace": ns,
                              "name": pod_name, "uid": pod_uid}, "addresses": [address],
                              "conditions": {"ready": True, "serving": True, "terminating": False}}],
            }]}
        self.provision.get.side_effect = lambda kind, name: self.objects[kind, name]

        def kube(verb, kind, flag, label, output, format_):
            self.assertEqual((verb, kind, flag, output, format_), ("get", "endpointslices", "-l", "-o", "json"))
            return json.dumps(self.slices[label.split("=", 1)[1]])

        self.provision.kube.side_effect = kube

    def test_matches_current_service_selection_and_detects_version_change(self):
        first = evidence.observe(self.provision, self.targets)
        self.assertEqual(first["front"][0][2], uid(5))
        self.assertEqual(first["dns"][0][2], uid(7))
        self.assertEqual(evidence.observe(self.provision, list(reversed(self.targets))), first)
        self.slices["front-transport"]["items"][0]["metadata"]["resourceVersion"] = "5"
        self.assertNotEqual(evidence.observe(self.provision, self.targets), first)

    def test_refuses_dormant_unready_wrong_owner_and_truncated_selection(self):
        baseline_objects, baseline_slices = deepcopy(self.objects), deepcopy(self.slices)
        for condition in ("selector", "unready", "unknown-owner", "pagination", "wrong-ip"):
            self.objects, self.slices = deepcopy(baseline_objects), deepcopy(baseline_slices)
            listing = self.slices["dns-transport"]
            endpoint = listing["items"][0]["endpoints"][0]
            if condition == "selector":
                self.objects["service", "dns-transport"]["spec"]["selector"] = {"slot": "standby"}
            elif condition == "unready":
                endpoint["conditions"]["terminating"] = True
            elif condition == "unknown-owner":
                self.objects["pod", "dns-pod"]["metadata"]["ownerReferences"][0]["uid"] = uid(100)
            elif condition == "pagination":
                listing["metadata"] = {"continue": "next"}
            else:
                endpoint["addresses"] = ["192.0.2.42"]
            with self.subTest(condition=condition), self.assertRaises(ProvisionError):
                evidence.observe(self.provision, self.targets)
