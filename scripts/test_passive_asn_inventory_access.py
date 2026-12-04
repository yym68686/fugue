from copy import deepcopy
import unittest

from scripts import passive_asn_inventory_access as access


UID = "937bc346-40ad-4416-8b73-adf44f668bad"


class PassiveInventoryAccessTest(unittest.TestCase):
    def setUp(self):
        self.account = {"kind": "ServiceAccount", "metadata": {"namespace": "test-system", "name": access.WORKER,
                                                              "uid": UID}, "automountServiceAccountToken": False}

    def test_only_namespace_lists_and_named_dns_node_reads(self):
        role, node_role, binder, node_binder = access.plan("test-system", self.account, UID, ["us-east", "de.example"])
        self.assertEqual(role["metadata"]["namespace"], "test-system")
        self.assertEqual(role["rules"], [
            {"apiGroups": [""], "resources": ["pods", "services"], "verbs": ["list"]},
            {"apiGroups": ["discovery.k8s.io"], "resources": ["endpointslices"], "verbs": ["list"]},
        ])
        self.assertNotIn("namespace", node_role["metadata"])
        self.assertEqual(node_role["rules"], [{"apiGroups": [""], "resources": ["nodes"], "verbs": ["get"],
                                               "resourceNames": ["de.example", "us-east"]}])
        for bound, binding in ((role, binder), (node_role, node_binder)):
            self.assertEqual(binding["subjects"], [{"kind": "ServiceAccount", "namespace": "test-system",
                                                    "name": access.WORKER}])
            self.assertEqual(binding["roleRef"]["kind"], bound["kind"])
            self.assertEqual(binding["roleRef"]["name"], bound["metadata"]["name"])

    def test_refuses_broad_dns_inventory_and_account_drift(self):
        for nodes in ([], ["*"], ["node", "node"], ["one..two"], ["one/two"], [f"dns-{i}" for i in range(65)]):
            with self.subTest(nodes=nodes), self.assertRaisesRegex(ValueError, "bounded"):
                access.plan("test-system", self.account, UID, nodes)
        for change in (lambda a: a["metadata"].update(uid="other"), lambda a: a["metadata"].update(namespace="elsewhere"),
                       lambda a: a.update(automountServiceAccountToken=True), lambda a: a.update(secrets=[{"name": "old"}])):
            wrong = deepcopy(self.account)
            change(wrong)
            with self.assertRaisesRegex(ValueError, "dedicated"):
                access.plan("test-system", wrong, UID, ["node"])

    def test_checks_effective_permissions_and_does_not_accept_indeterminate_denials(self):
        for enabled in (True, False):
            calls = []

            def review(request):
                spec = request["spec"]
                attrs = spec["resourceAttributes"]
                calls.append(attrs)
                self.assertEqual(spec["user"], "system:serviceaccount:test-system:" + access.WORKER)
                self.assertIn("system:serviceaccounts:test-system", spec["groups"])
                reader = (attrs.get("namespace") == "test-system" and attrs["verb"] == "list"
                          and attrs["resource"] in {"pods", "services", "endpointslices"})
                node = attrs["resource"] == "nodes" and attrs["verb"] == "get" and attrs.get("name") == "approved"
                return {**request, "status": {"allowed": enabled and (reader or node)}}

            access.verify_permissions("test-system", self.account, UID, ["approved"], enabled=enabled, review=review)
            self.assertIn({"verb": "get", "resource": "pods", "namespace": "test-system", "subresource": "proxy"}, calls)
            self.assertIn({"verb": "get", "resource": "nodes"}, calls)
            self.assertIn({"verb": "get", "resource": "nodes", "name": "approved"}, calls)

        for status in ({"allowed": True}, {"allowed": False, "evaluationError": "incomplete"},
                       {"allowed": False, "denied": "unknown"}, {}):
            with self.subTest(status=status), self.assertRaisesRegex(ValueError, "effective permissions"):
                access.verify_permissions("test-system", self.account, UID, ["approved"], enabled=False,
                                          review=lambda request: {**request, "status": status})
