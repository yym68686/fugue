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
