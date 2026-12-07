from copy import deepcopy
import json
from unittest import TestCase
from unittest.mock import Mock, patch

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

    def test_dynamically_resolves_only_admitted_serving_backends(self):
        front, dns = self.targets
        address = "192.0.2.4"
        image = "registry.example/backend@sha256:" + "a" * 64
        services, backends = [], []
        for target in self.targets:
            role = target.role
            obj = self.objects["service", target.service]
            labels = {"app.kubernetes.io/component": role + "-active"}
            obj["metadata"]["labels"] = {"app.kubernetes.io/managed-by": (
                evidence.front_stage.MANAGER if role == "front" else evidence.dns_transport.MANAGER)}
            service_ports = [("https", 443, "TCP")] if role == "front" else [("tcp", 53, "TCP"), ("udp", 53, "UDP")]
            obj["spec"].update(selector=labels, type="ClusterIP", externalIPs=[address],
                               externalTrafficPolicy="Local",
                               ports=[{"name": name, "port": port, "targetPort": port, "protocol": proto}
                                      for name, port, proto in service_ports])
            if role == "dns":
                obj["spec"]["internalTrafficPolicy"] = "Local"
            digest = evidence.transport.digest(evidence.transport.service_projection(obj["spec"], probe=role == "dns"))
            obj["metadata"]["annotations"] = {"transport.fugue.dev/phase": "serving",
                                               "transport.fugue.dev/generation": "7",
                                               "transport.fugue.dev/digest": digest}
            services.append(obj)
            backends.append(({"role": role, "uid": target.workload_uid, "container": role, "image": image},
                             {"matchLabels": labels}))
            pod = self.objects["pod", role + "-pod"]
            pod["metadata"]["labels"] = {**labels, "fugue.io/edge-group-id": "test-group"}
            pod["spec"]["containers"] = [{"name": role, "image": image}]
            pod["status"]["containerStatuses"] = [{"name": role, "imageID": image, "ready": True,
                                                    "containerID": "fixture-runtime", "state": {"running": {}}}]
        node = {"metadata": {"name": dns.node}, "status": {"addresses": [{"address": address}]}}
        call_kube = self.provision.kube.side_effect

        def kube(*args):
            if args[:2] == ("get", "services"):
                return json.dumps({"items": services})
            if args[:3] == ("get", "node", dns.node):
                return json.dumps(node)
            return call_kube(*args)

        self.provision.kube.side_effect = kube
        routes = [{"id": front.node, "public_ipv4": address, "edge_group_id": "test-group"}]
        with patch.object(evidence, "authority_snapshot", return_value=(routes, [dns.node])) as authority:
            opts = {"approved_dns_nodes": (dns.node,)}
            with self.assertRaisesRegex(ProvisionError, "differs from the Worker inventory grant"):
                evidence.discover(self.provision, "primary", 914, backends, approved_dns_nodes=("different-node",))
            result = evidence.discover(self.provision, "primary", 914, backends, **opts)
            self.assertEqual(result["front"][0][2], uid(5))
            self.assertEqual(result["dns"][0][2], uid(7))
            authority.assert_called_with(self.provision, "primary", 914)
            standby = backends[0][0], {"matchLabels": {"app.kubernetes.io/component": "front-standby"}}
            with self.assertRaisesRegex(ProvisionError, r"uniquely admitted backend: front/front-transport \(no admission\)"):
                evidence.discover(self.provision, "primary", 914, [standby, backends[1]], **opts)
            # Report every missing or ambiguous serving choice from the
            # admitted inventory rather than stopping after the first Front.
            with self.assertRaisesRegex(ProvisionError,
                    r"dns/dns-transport \(ambiguous admission\), front/front-transport \(no admission\)"):
                evidence.discover(self.provision, "primary", 914, [standby, backends[1], backends[1]], **opts)
            with patch.dict(services[0]["metadata"], name="front\nnot-safe"):
                with self.assertRaisesRegex(ProvisionError, r"invalid identity$"):
                    evidence.discover(self.provision, "primary", 914, [standby, backends[1]], **opts)
            self.objects["pod", "front-pod"]["status"]["containerStatuses"][0]["imageID"] = "different"
            with self.assertRaisesRegex(ProvisionError, "admitted image"):
                evidence.discover(self.provision, "primary", 914, backends, **opts)
            services[1]["metadata"]["annotations"]["transport.fugue.dev/digest"] = "unreviewed"
            with self.assertRaisesRegex(ProvisionError, "published declaration"):
                evidence.discover(self.provision, "primary", 914, backends, **opts)

    def test_reports_only_running_selected_backend_for_admission_gap(self):
        front = self.targets[0]
        image = "registry.example/backend@sha256:" + "a" * 64
        revision = "b" * 40
        pod = self.objects["pod", "front-pod"]
        service = self.objects["service", front.service]
        service["metadata"]["annotations"] = {"transport.fugue.dev/generation": "7"}
        pod["metadata"]["annotations"] = {"fugue.pro/oci-revision": revision}
        pod["metadata"]["ownerReferences"][0].update(apiVersion="apps/v1", name="front-daemon")
        container = {"name": "edge-front", "image": image}
        pod["spec"]["containers"] = [container]
        pod["status"]["containerStatuses"] = [{"name": "edge-front", "imageID": image, "ready": True,
                                               "containerID": "fixture-runtime", "state": {"running": {}}}]
        self.objects["daemonset", "front-daemon"] = {
            "metadata": {"name": "front-daemon", "namespace": "fixture-zone", "uid": front.workload_uid, "generation": 3},
            "spec": {"template": {"metadata": {"annotations": pod["metadata"]["annotations"]},
                                  "spec": {"containers": [container]}}},
            "status": {"observedGeneration": 3},
        }
        target = evidence.Target(front.role, front.service, front.service_uid, "", front.node, service_version="4")
        result = evidence.observe_admission_gap(self.provision, target)
        self.assertEqual(result, {
            "role": "front", "service": front.service, "serviceUID": front.service_uid,
            "serviceResourceVersion": "4", "transportGeneration": 7, "daemonSet": "front-daemon",
            "daemonSetUID": front.workload_uid, "daemonSetGeneration": 3, "pod": "front-pod", "podUID": uid(5),
            "image": image, "diagnosticRenewerPresent": False, "podResourceVersion": "4",
            "endpointSliceVersions": ((uid(6), "4"),), "ociRevision": revision,
        })
        service["metadata"]["resourceVersion"] = "5"
        with self.assertRaisesRegex(ProvisionError, "Service selection changed"):
            evidence.observe_admission_gap(self.provision, target)
        service["metadata"]["resourceVersion"] = "4"
        pod["status"]["containerStatuses"][0]["imageID"] = "registry.example/backend@sha256:" + "c" * 64
        with self.assertRaisesRegex(ProvisionError, "not running the pinned image"):
            evidence.observe_admission_gap(self.provision, target)

    def test_authority_requires_current_owner_and_comparison_reference(self):
        self.provision.identity_sql.return_value = "SELECT 1;"
        present = {"front": [{"id": "front-node", "edge_group_id": "group"}],
                   "dns": ["2-dns-node.example"], "ready": True, "reference": True}
        self.provision.sql.return_value = "1\n" + json.dumps(present)
        front, dns = evidence.authority_snapshot(self.provision, "primary", 914)
        self.assertEqual((front, dns), (present["front"], present["dns"]))
        query = self.provision.sql.call_args.args[1]
        self.assertIn("REPEATABLE READ READ ONLY", query)
        self.assertIn("to_timestamp(914)", query)
        for bad in ({"ready": False}, {"reference": False}, {"front": []}, {"dns": ["invalid/node"]}):
            self.provision.sql.return_value = "1\n" + json.dumps({**present, **bad})
            with self.subTest(bad=bad), self.assertRaises(ProvisionError):
                evidence.authority_snapshot(self.provision, "primary", 914)

    def test_preflight_binds_current_meaningful_api_reference_and_serving_fleet(self):
        self.provision.find_primary.return_value = ("primary", uid(18))
        self.provision.identity_sql.return_value = "SELECT 1;"
        self.provision.sql.return_value = "1\n914"
        admitted = ("backend",)
        options = {"approved_dns_nodes": ("dns-node",), "clock": lambda: 1000}
        fleet = {"front": ("front-a", "front-b"), "dns": ("dns-a",)}
        with patch.object(evidence, "discover", return_value=fleet) as discover:
            self.assertEqual(evidence.verify_ready_fleet(self.provision, admitted, **options),
                             {"referenceAt": 914, "fronts": 2, "dns": 1})
            discover.assert_called_once_with(self.provision, "primary", 914, admitted,
                                             approved_dns_nodes=("dns-node",))
            sql = self.provision.sql.call_args.args[1]
            self.assertIn("REPEATABLE READ READ ONLY", sql)
            self.assertIn("doc->'meaningful' = 'true'::jsonb", sql)
            self.assertIn("owner_v1() = 'api'", sql)
            for malformed in ("1", "1\ntext", "1\n500", "1\n1006"):
                self.provision.sql.return_value = malformed
                with self.subTest(malformed=malformed), self.assertRaises(ProvisionError):
                    evidence.verify_ready_fleet(self.provision, admitted, **options)
            self.provision.sql.side_effect = ("1\n914", "1\n915")
            with self.assertRaisesRegex(ProvisionError, "reference changed"):
                evidence.verify_ready_fleet(self.provision, admitted, **options)
            self.provision.sql.side_effect = None
            self.provision.sql.return_value = "1\n914"
            self.provision.find_primary.side_effect = (("primary", uid(18)), ("new-primary", uid(19)))
            with self.assertRaisesRegex(ProvisionError, "primary or reference changed"):
                evidence.verify_ready_fleet(self.provision, admitted, **options)
