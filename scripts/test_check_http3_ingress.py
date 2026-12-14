import unittest

from scripts.check_http3_ingress import check_pod, check_port


class IngressGuard(unittest.TestCase):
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
