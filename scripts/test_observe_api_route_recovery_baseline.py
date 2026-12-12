import json
import unittest
from unittest.mock import Mock

from scripts.observe_api_route_recovery_baseline import SCHEMA, observe, runtime_options, target
from scripts.provision_observation_worker_database import ProvisionError
from scripts.test_verify_route_recovery_schedule_comparison import preview


class RouteRecoveryBaselineTest(unittest.TestCase):
    def test_internal_observer_requires_disabled_checkpoints(self):
        env = [{"name": "FUGUE_EDGE_CAPACITY_OBSERVER", "value": "internal"}]
        template = {"spec": {"containers": [{"name": "api", "env": env}]}}
        runtime_options(template, {"container": "api"})
        env.append({"name": "FUGUE_ROUTE_RECOVERY_CHECKPOINT", "value": "fenced"})
        with self.assertRaises(ProvisionError):
            runtime_options(template, {"container": "api"})

    def test_requires_the_exact_api_image_and_known_runtime_options(self):
        request = {"schema": SCHEMA, "revision": "a" * 40, "image": "ghcr.io/yym68686/fugue-api@sha256:" + "b" * 64, "request": 1}
        component = target(request)
        self.assertEqual(component["replicas"], 2)
        for bad in ({"revision": "main"}, {"request": True}, {"image": "another-image@sha256:" + "b" * 64}):
            with self.subTest(bad=bad), self.assertRaises(ProvisionError):
                target({**request, **bad})
        env = [{"name": "FUGUE_EDGE_CAPACITY_OBSERVER", "value": "external"}]
        template = {"spec": {"containers": [{"name": "api", "env": env}]}}
        runtime_options(template, component)
        env.append({"name": "FUGUE_ROUTE_RECOVERY_CHECKPOINT", "value": "invalid"})
        with self.assertRaises(ProvisionError):
            runtime_options(template, component)

    def test_observe_reports_empty_schedule_and_rejects_replaced_api(self):
        ready = ("deployment", 2, [("api-1", "pod-1"), ("api-2", "pod-2")])
        result = preview()
        result["schedule"]["due"] = 0
        provision = Mock()
        provision.kube.return_value = json.dumps(result)
        component = {"image": "fixture-image", "revision": "fixture-revision", "container": "api"}
        check = Mock(return_value=ready)
        report = observe(provision, component, check)
        self.assertFalse(report["hasDueWork"])
        self.assertEqual(report["baseline"], result)
        self.assertEqual(check.call_count, 2)
        provision.kube.assert_called_once_with("exec", "api-1", "-c", "api", "--", "/usr/local/bin/fugue-api", "route-recovery-baseline")
        check.side_effect = [ready, ("deployment", 3, ready[2])]
        with self.assertRaisesRegex(ProvisionError, "changed"):
            observe(provision, component, check)
