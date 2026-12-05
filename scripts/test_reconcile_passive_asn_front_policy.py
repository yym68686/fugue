from copy import deepcopy
import json
import unittest
from unittest.mock import Mock, patch

from scripts import reconcile_passive_asn_front_policy as front


class ReconcileFrontPolicyTest(unittest.TestCase):
    def setUp(self):
        self.config = {"namespace": "demo", "policyUID": "test-policy"}
        self.labels = {"app.kubernetes.io/component": "example", "fugue.io/edge-node": "test-node"}
        self.selector = {"matchLabels": self.labels}
        self.spec = {
            "podSelector": self.selector,
            "policyTypes": ["Ingress"],
            "ingress": [{"ports": [{"port": 443}]}],
        }
        self.policy = {
            "metadata": {"name": "test-front-asn-observation", "uid": "test-policy", "resourceVersion": "3"},
            "spec": deepcopy(self.spec),
        }
        del self.policy["spec"]["podSelector"]["matchLabels"]["fugue.io/edge-node"]
        self.updated = deepcopy(self.policy)
        self.updated["metadata"]["resourceVersion"] = "4"
        self.updated["spec"] = self.spec
        self.serving = {"podUID": "test-pod"}

    def test_only_exact_node_pin_is_allowed(self):
        pods = [{"metadata": {"namespace": "demo", "labels": self.labels}}]
        self.assertEqual(front.policy_change(self.policy["spec"], self.spec, pods, "demo", "test-node"), self.selector)
        self.assertIsNone(front.policy_change(self.spec, self.spec, pods, "demo", "test-node"))
        bad = deepcopy(self.policy["spec"])
        bad["ingress"] = []
        with self.assertRaisesRegex(ValueError, "beyond the exact node pin"):
            front.policy_change(bad, self.spec, pods, "demo", "test-node")
        other = {"metadata": {"namespace": "demo", "labels": {**self.labels, "fugue.io/edge-node": "another-node"}}}
        with self.assertRaisesRegex(ValueError, "change the set of live Pods"):
            front.policy_change(self.policy["spec"], self.spec, pods + [other], "demo", "test-node")

    def test_only_one_selector_is_written_and_its_predecessor_is_compared(self):
        before = self.policy, self.selector, self.serving
        fence = Mock()
        run = Mock(side_effect=[self.updated, self.updated])
        with patch.object(front, "snapshot", side_effect=[before, before, (self.updated, None, self.serving)]):
            self.assertTrue(front.reconcile(self.config, run, fence)["changed"])
        dry, live = (c.args for c in run.call_args_list)
        self.assertEqual(dry, (*live, "--dry-run=server"))
        self.assertEqual(live[:3], ("patch", "networkpolicy", "test-front-asn-observation"))
        self.assertEqual([(op["op"], op["path"]) for op in json.loads(live[live.index("-p") + 1])],
                         [("test", "/metadata/uid"), ("test", "/metadata/resourceVersion"),
                          ("test", "/spec"), ("replace", "/spec/podSelector")])
        fence.assert_called_once_with()

    def test_front_change_before_write_stops_after_dry_run(self):
        before = self.policy, self.selector, self.serving
        fence, run = Mock(), Mock(return_value=self.updated)
        with patch.object(front, "snapshot", side_effect=[before, (self.policy, self.selector, {"podUID": "other"})]):
            with self.assertRaisesRegex(ValueError, "changed before patch"):
                front.reconcile(self.config, run, fence)
        run.assert_called_once()
        self.assertEqual(run.call_args.args[-1], "--dry-run=server")
        fence.assert_not_called()

    def test_already_applied_requires_no_write(self):
        fence, run = Mock(), Mock()
        with patch.object(front, "snapshot", return_value=(self.updated, None, self.serving)):
            self.assertFalse(front.reconcile(self.config, run, fence)["changed"])
        run.assert_not_called()
        fence.assert_not_called()
