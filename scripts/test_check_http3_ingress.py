import json
import subprocess
import unittest

from scripts.check_http3_ingress import check_idle, listener_sessions
from unittest.mock import patch

from scripts.check_http3_ingress import (check_pod, check_port, check_repair,
                                         listener_service, service_endpoint, verify_activation)

TEST_ENVIRONMENT = "unit"


class IngressGuard(unittest.TestCase):
    def test_listener_waits_for_active_connections_or_requests_and_missing_metrics(self):
        idle = "fugue_http3_connections 0\nfugue_http3_requests_active 0\n"
        self.assertEqual(listener_sessions(idle), {"connections": 0, "requests_active": 0})
        with patch("scripts.observe_front_candidate.read_text") as read:
            for metrics in ("", idle + idle, idle.replace("connections 0", "connections 1"),
                            idle.replace("active 0", "active 2")):
                read.return_value = metrics
                with self.assertRaises(ValueError):
                    check_idle("system", {"metadata": {"name": "listener"}})

    def test_disconnected_read_requires_both_durable_state_and_live_readiness(self):
        activation = dict(active_slot="a", generation=5, bundle_generation="bundle", edge_group_id="group",
                          worker_source_commit="revision", worker_image_digest="image", authority="edge-control")
        ready = dict(active_slot="a", activation_generation=5, bundle_generation="bundle", status="ok",
                     worker_source_commit="revision", worker_image_digest="image", route_authority="edge-control")
        def reply(body):
            return subprocess.CompletedProcess([], 0, json.dumps(body))
        eof = subprocess.CompletedProcess([], 1, "", "EOF")
        with patch("scripts.observe_front_candidate.time.sleep"), patch("subprocess.run") as run:
            run.side_effect = [eof, reply(activation), reply(ready)]
            verify_activation("test", "front", activation, False)
            self.assertEqual(run.call_count, 3)
            self.assertEqual(run.call_args_list[0].args, run.call_args_list[1].args)
            self.assertTrue(run.call_args_list[2].args[0][-1].endswith("/proxy/readyz"))
            for replies in ([eof]*3, [reply(dict(activation, generation=6))],
                            [reply(activation), reply(dict(ready, active_slot="b"))],
                            [subprocess.CompletedProcess([], 0, "{")]):
                with self.subTest(replies=replies), self.assertRaises(ValueError):
                    run.side_effect = replies
                    verify_activation("test", "front", activation, False)

    def test_readiness_has_no_public_or_nonlocal_path(self):
        selector = {"component": "listener"}
        udp = {"kind": "Service", "metadata": {"name": "listener"}, "spec": {"selector": selector}}
        health = {"kind": "Service", "metadata": {"name": "listener-health"}, "spec": {
            "type": "ClusterIP", "internalTrafficPolicy": "Local", "selector": selector,
            "ports": [{"name": "health", "protocol": "TCP", "port": 7834, "targetPort": 7834}]}}
        self.assertIs(listener_service([health, udp], "listener"), udp)
        for change in ({"externalIPs": ["192.0.2.1"]}, {"type": "NodePort"}, {"publishNotReadyAddresses": True},
                       {"internalTrafficPolicy": "Cluster"}, {"selector": {}}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                listener_service([udp, dict(health, spec={**health["spec"], **change})], "listener")

    def test_policy_recovery_is_bound_to_previous_access_and_both_tcp_ports(self):
        labels = {"app.kubernetes.io/component": "front", "node": "one"}
        previous = {"podSelector": {"matchLabels": {"app": "worker"}}, "ingress": [
            {"from": [{"podSelector": {"matchLabels": {"app": "quic"}}}], "ports": [{"port": 18443}]}]}
        pin = {"policyUID": "policy", "generation": 1}
        live = {"metadata": {"uid": "policy", "generation": 1}, "spec": previous}
        rule = {"from": [{"podSelector": {"matchLabels": labels}}], "ports": [{"port": 18080}, {"port": 18443}]}
        desired = {**previous, "ingress": previous["ingress"] + [rule]}
        def verify(target):
            check_repair(previous, live, target, pin, labels, [18080, 18443])
        verify(desired)
        for target in (previous, {**desired, "ingress": [rule]}, {**desired, "podSelector": {}}):
            with self.assertRaises(ValueError):
                verify(target)
        rule["ports"].pop()
        with self.assertRaises(ValueError):
            verify(desired)
        live["metadata"]["generation"] += 1
        with self.assertRaisesRegex(ValueError, "predecessor"):
            verify(desired)

    def test_repair_still_requires_the_exact_endpoint(self):
        svc = {"metadata": {"uid": "service", "name": "public"}}
        ep = {"targetRef": {"uid": "front"}, "conditions": {"ready": False}}
        slices = [{"metadata": {"labels": {"kubernetes.io/service-name": "public"},
                   "ownerReferences": [{"uid": "service"}]}, "endpoints": [ep]}]
        service_endpoint(svc, slices, "front", require_ready=False)
        with self.assertRaises(ValueError):
            service_endpoint(svc, slices, "front")
        with self.assertRaises(ValueError):
            service_endpoint(svc, slices, "foreign", require_ready=False)

    def test_no_mixed_service_or_nodeport_ownership(self):
        address = "192.0.2.1"
        tcp = {"protocol": "TCP", "port": 443}
        udp = {"protocol": "UDP", "port": 443}
        check_port([{"spec": {"externalIPs": [address], "ports": [tcp]}}], address)
        check_port([{"spec": {"externalIPs": ["192.0.2.2"], "ports": [udp]}}], address)
        for claim in [
            {"spec": {"externalIPs": [address], "ports": [tcp, udp]}},
            {"spec": {"ports": [udp]}, "status": {"loadBalancer": {"ingress": [{"ip": address}]}}},
            {"spec": {"ports": [{"protocol": "UDP", "port": 8443, "nodePort": 443}]}},
        ]:
            with self.subTest(claim=claim), self.assertRaisesRegex(ValueError, "already owns"):
                check_port([claim], address)

    def test_exact_ready_predecessor(self):
        pod = {"metadata": {"namespace": "ns", "uid": "pod-a", "annotations": {"fugue.pro/oci-revision": "rev"}},
               "spec": {"nodeName": "node-a"}, "status": {"conditions": [{"type": "Ready", "status": "True"}]}}
        args = ([pod], "pod-a", "node-a", "ns", "rev")
        self.assertIs(check_pod(*args), pod)
        for i in range(1, len(args)):
            with self.subTest(field=i), self.assertRaises(ValueError):
                check_pod(*args[:i], "other", *args[i+1:])
        pod["metadata"]["deletionTimestamp"] = "2026-01-01T00:00:00Z"
        with self.assertRaisesRegex(ValueError, "no longer serving"):
            check_pod(*args)
        del pod["metadata"]["deletionTimestamp"]
        pod["status"]["conditions"][0]["status"] = "False"
        with self.assertRaisesRegex(ValueError, "no longer serving"):
            check_pod(*args)

    def test_separate_caddy_and_shared_material_are_exactly_bound(self):
        from scripts.check_http3_ingress import check_worker

        digest = "sha256:" + "a" * 64
        caddy = "registry.example/caddy@sha256:" + "b" * 64
        activation = {"worker_image_digest": digest, "active_slot": "a"}
        pins = {"workerCaddyImage": caddy}
        worker = {"spec": {"containers": [
            {"name": "edge", "image": "registry.example/edge@" + digest,
             "env": [{"name": "FUGUE_EDGE_CADDY_TLS_MODE", "value": "shared-only"}]},
            {"name": "caddy", "image": caddy, "ports": [{"hostPort": 18443, "containerPort": 18443}]}
        ], "volumes": [
            {"name": "activation-state", "hostPath": {"path": "/test/state"}},
            {"name": "caddy-data", "hostPath": {"path": "/test/data"}},
            {"name": "caddy-static-tls", "secret": {"secretName": "shared-cert"}}]}}
        listener = {"env": [{"name": "FUGUE_HTTP3_AUTHORITIES", "value": "worker"}],
                    "volumeMounts": [{"name": key, "readOnly": True, "mountPath": "/"+key}
                                     for key in ("activation", "tls", "static")]}
        pod = {"volumes": [
            {"name": "activation", "hostPath": {"path": "/test/state", "type": "Directory"}},
            {"name": "tls", "hostPath": {"path": "/test/data/caddy/fugue-loaded-certificates", "type": "Directory"}},
            {"name": "static", "secret": {"secretName": "shared-cert", "defaultMode": 256, "optional": False}}]}
        check_worker(worker, activation, pins, listener, pod)
        for obj, key, replacement in [
            (pins, "workerCaddyImage", "other@" + digest),
            (activation, "active_slot", "b"),
            (worker["spec"]["containers"][0], "image", caddy),
            (listener["volumeMounts"][1], "readOnly", False),
            (pod["volumes"][2]["secret"], "secretName", "another-secret"),
            (pod["volumes"][1]["hostPath"], "path", "/test/data"),
        ]:
            saved = obj[key]
            obj[key] = replacement
            with self.subTest(key=key), self.assertRaises(ValueError):
                check_worker(worker, activation, pins, listener, pod)
            obj[key] = saved
