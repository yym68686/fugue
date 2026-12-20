from copy import deepcopy
import unittest

from scripts import observe_unselected_dns as observer
from scripts.test_check_unselected_dns_roll import CLUSTER_UID, DNS, NS, NS_UID, POD_UID, inventory


CONFIG = {"schema": "fugue.unselected-dns-observation/v1", "namespace": NS, "namespaceUID": NS_UID, "clusterUID": CLUSTER_UID, "workloads": [DNS]}
REVISION = {"fugue.pro/oci-revision": "1" * 40, "fugue.pro/production-config-sha": "2" * 40}


class Inventory:
    def __init__(self):
        self.workload, self.pods, self.services, self.slices = inventory()
        self.workload["metadata"]["annotations"] = dict(REVISION)
        self.workload["spec"]["template"]["metadata"]["annotations"] = dict(REVISION)
        self.pods[0]["metadata"]["annotations"] = dict(REVISION)
        self.workloads = [self.workload]

    def read(self, verb, kind, *args):
        if verb != "get":
            raise AssertionError("observation must be read-only")
        if kind == "namespace":
            return {"metadata": {"uid": {"kube-system": CLUSTER_UID, NS: NS_UID}[args[0]]}}
        return {"items": deepcopy({"daemonsets": self.workloads, "pods": self.pods, "services": self.services, "endpointslices": self.slices}[kind])}


class ObserveStandbyTest(unittest.TestCase):
    def test_discovers_the_same_scoped_pods_as_the_release_guard(self):
        inv = Inventory()
        queries = []

        def read(verb, kind, *args):
            if kind == "pods":
                queries.append(args)
            return inv.read(verb, kind, *args)

        self.assertTrue(observer.observe(CONFIG, read=read)["workloads"][DNS]["unselected"])
        self.assertEqual(queries, [("-n", NS, "-l", "app=dns,slot=standby", "-o", "json")] * 2)
        inv.workload["spec"]["selector"]["matchExpressions"] = []
        queries.clear()
        self.assertFalse(observer.observe(CONFIG, read=read)["workloads"][DNS]["unselected"])
        self.assertFalse(queries)

    def test_pins_live_predecessor_without_authorizing_it(self):
        inv = Inventory()
        result = observer.observe(observer.load(CONFIG), read=inv.read)
        self.assertFalse(result["authorizesRollout"])
        witness = result["workloads"][DNS]
        self.assertTrue(witness["unselected"])
        observer.guard.load(witness["predecessor"])
        self.assertEqual(witness["predecessor"]["podUID"], POD_UID)
        self.assertEqual(witness["configRevision"], "2" * 40)
        self.assertEqual(witness["ociRevision"], "1" * 40)

    def test_reports_selection_and_missing_without_a_rollout_pin(self):
        inv = Inventory()
        inv.services[0]["spec"]["selector"] = {"slot": "standby"}
        result = observer.observe(observer.load({**CONFIG, "workloads": [DNS, "absent"]}), read=inv.read)
        for name, reason in ((DNS, "selected by a Service"), ("absent", "not found")):
            witness = result["workloads"][name]
            self.assertFalse(witness["unselected"])
            self.assertNotIn("predecessor", witness)
            self.assertIn(reason, witness["reason"])

    def test_does_not_pin_a_different_release(self):
        inv = Inventory()
        inv.pods[0]["metadata"]["annotations"]["fugue.pro/oci-revision"] = "3" * 40
        witness = observer.observe(CONFIG, read=inv.read)["workloads"][DNS]
        self.assertFalse(witness["unselected"])
        self.assertIn("revisions", witness["reason"])

    def test_refuses_changed_process_and_wrong_cluster(self):
        inv = Inventory()
        for wrong_cluster in (False, True):
            def read(verb, kind, *args):
                result = inv.read(verb, kind, *args)
                if kind == "pods":
                    inv.pods[0]["status"]["containerStatuses"][0]["restartCount"] += 1
                if kind == "namespace" and wrong_cluster:
                    result["metadata"]["uid"] = POD_UID
                return result

            with self.subTest(wrong_cluster=wrong_cluster), self.assertRaisesRegex(ValueError, "incarnation" if wrong_cluster else "changed during"):
                observer.observe(CONFIG, read=read)

    def test_declaration_scope_is_explicit_and_bounded(self):
        for names in ([], [DNS, DNS], ["*"], [f"dns-{i}" for i in range(5)]):
            with self.subTest(names=names), self.assertRaises(ValueError):
                observer.load({**CONFIG, "workloads": names})
