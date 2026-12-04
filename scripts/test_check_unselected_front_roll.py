from copy import deepcopy
import unittest
from unittest.mock import Mock, patch

from scripts import check_unselected_front_roll as guard
from scripts.check_unselected_front_roll import check_sessions


HEADER = "sl local_address rem_address st"
LISTENERS = "0: 00000000:0050 00000000:0000 0A\n1: 00000000:01BB 00000000:0000 0A"
SOCKET = "2: 0100007F:01BB 0100007F:AC01 01"


class RolloutSessionTests(unittest.TestCase):
    def test_only_live_listener_side_sessions_count(self):
        tcp = f"{HEADER}\n{LISTENERS}\n{SOCKET}\n{HEADER}\n"
        outbound = "3: 0100007F:ABCD 0100007F:6F1B 01"
        time_wait = "4: 0100007F:01BB 0100007F:AC01 06"
        self.assertEqual(check_sessions(f"{tcp}{outbound}\n{time_wait}\n", 1), 1)
        with self.assertRaisesRegex(ValueError, "exceeding authorized limit"):
            check_sessions(f"{tcp}{SOCKET}\n", 1)

    def test_incomplete_inventory_never_means_zero(self):
        for tcp in (f"{HEADER}\n{LISTENERS}", f"{HEADER}\n{HEADER}"):
            with self.assertRaisesRegex(ValueError, "complete TCP inventories"):
                check_sessions(tcp, 1)


class PinnedTransportTests(unittest.TestCase):
    def setUp(self):
        def uid(value):
            return "80000000-1000-1000-1000-" + f"{value:012d}"

        # Public IP syntax is separately checked; this fixture tests only the
        # transport selection/digest and authorization boundaries.
        self.config = {"schema": guard.PINNED_TRANSPORT, "namespace": "test", "group": "test-group",
                       "node": "test-node", "address": "192.0.2.1", "daemonSet": "standby",
                       "daemonSetUID": uid(1), "daemonSetGeneration": 5, "oldUID": uid(2), "frontUID": uid(3),
                       "maxSessions": 0, "probeFollowsServing": False}
        self.services = {}
        kube = guard.transport.kube
        stage = guard.transport.stage
        for i, key in enumerate(("serving", "probe"), 4):
            probe = key == "probe"
            spec = {"selector": {"slot": "active"}, "externalIPs": [self.config["address"]],
                    "ports": [{"name": key, "protocol": "TCP", "port": 15443 if probe else 443,
                               "targetPort": 443}], "type": "ClusterIP", "externalTrafficPolicy": "Local"}
            digest = kube.digest(guard.transport.replacement.projection(spec, probe=probe))
            self.config[key] = {"name": key, "uid": uid(i), "generation": 1, "digest": digest}
            self.services[key] = {"metadata": {"namespace": "test", "name": key, "uid": uid(i),
                                               "labels": {"app.kubernetes.io/managed-by": kube.MANAGER if probe else stage.MANAGER},
                                               "annotations": {kube.GENERATION: "1", kube.DIGEST: digest}},
                                  "spec": spec}
        self.services["serving"]["metadata"]["annotations"]["transport.fugue.dev/phase"] = "serving"
        self.active = {"metadata": {"uid": self.config["frontUID"]}}
        self.old = {"metadata": {"labels": {"slot": "standby"}}, "status": {"podIP": "192.0.2.2"}}

    def test_pins_legacy_probe_without_relaxing_selector_or_endpoint_rules(self):
        c = guard.transport.Cluster(self.config)
        c.get = Mock(side_effect=lambda _, name: self.services[name])
        c.list = Mock(side_effect=lambda resource, *_: {"pods": [self.active],
                      "services": list(self.services.values()), "endpointslices": []}[resource])
        with patch.object(guard.transport.stage, "selected_endpoint_witness") as endpoints:
            self.assertEqual(guard.pinned_ingress(c, {"slot": "standby"}, self.old), self.active)
            self.assertEqual(endpoints.call_count, 2)
            with self.assertRaisesRegex(ValueError, "selector could admit"):
                guard.pinned_ingress(c, {"slot": "active"}, self.old)
            with self.assertRaisesRegex(ValueError, "immutable binding"):
                c.ingress({"slot": "standby"}, self.old)
            probe = self.services["probe"]["metadata"]["annotations"]
            probe[guard.transport.kube.FOLLOWS_SERVING] = self.config["serving"]["uid"]
            with self.assertRaisesRegex(ValueError, "probe Service selected"):
                guard.pinned_ingress(c, {"slot": "standby"}, self.old)
            self.config["probeFollowsServing"] = True
            self.assertEqual(guard.pinned_ingress(c, {"slot": "standby"}, self.old), self.active)
            self.config["probe"]["digest"] = "sha256:" + "a" * 64
            with self.assertRaisesRegex(ValueError, "immutable binding"):
                guard.pinned_ingress(c, {"slot": "standby"}, self.old)

    def test_v2_declaration_requires_digests_and_explicit_coupling(self):
        reviewed = {**self.config, "address": "8.8.8.8"}
        self.assertEqual(guard.validate(reviewed), reviewed)
        without_digest = deepcopy(reviewed)
        del without_digest["probe"]["digest"]
        with self.assertRaisesRegex(ValueError, "exact ingress"):
            guard.validate(without_digest)
        with self.assertRaisesRegex(ValueError, "exact unselected"):
            guard.validate({**reviewed, "probeFollowsServing": "false"})
