import json
import unittest
from unittest.mock import Mock, patch

from scripts import apply_database_import_handoff as handoff
from scripts.provision_observation_worker_database import ProvisionError
from scripts.verify_database_import_standby import QUEUE_POLL_METRIC


PRIMARY = ("postgres-1", "primary-uid")
WORKER = {"revision": "a" * 40}
ROLLBACK = ("b" * 40, "ghcr.io/example/worker@sha256:" + "a" * 64)
FLOOR = "c" * 40
ACTIVE = {"owner": "worker", "fenced": True, "transferUnix": 100}
APIS = [("api-pod-1", "api-uid-1"), ("api-pod-2", "api-uid-2")]


class ApplyDatabaseImportHandoffTest(unittest.TestCase):
    def test_denies_a_rollback_outside_the_schema_floor(self):
        runtime = {"live": {"schemaReplayCompatible": True}, "rollback": {"schemaReplayCompatible": False}}
        with self.assertRaisesRegex(ProvisionError, "rollback schema consumer"):
            handoff.check_runtime_boundaries({"api": runtime}, {"present": False})

    @patch.object(handoff, "active_database_targets", return_value=[
        {"namespace": "fg-tenant", "cluster": "current", "endpoint": "stable", "id": "db-id", "tenant": "tenant",
         "project": "project", "ownerApp": ""},
    ])
    def test_probes_the_bound_endpoint_from_the_exact_worker_after_policy_admission(self, _targets):
        provision = Mock()
        provision.config = {"namespace": "fugue-system"}
        cluster = {"metadata": {"name": "current", "labels": {"app.kubernetes.io/managed-by": "fugue",
                                                            "fugue.pro/backing-service-id": "db-id",
                                                            "fugue.pro/tenant-id": "tenant",
                                                            "fugue.pro/project-id": "project"}},
                   "status": {"readyInstances": 1}}
        policy = {"metadata": {"name": "fugue-pg-ingress-current", "labels": {"network.fugue.dev/postgres-service-id": "db-id"}},
                  "spec": {"policyTypes": ["Ingress"], "podSelector": {"matchLabels": {"cnpg.io/cluster": "current"}},
                           "ingress": [{"ports": [{"protocol": "TCP", "port": 5432}],
                                        "from": [{"namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": "fugue-system"}},
                                                  "podSelector": {"matchLabels": handoff.WORKER_LABELS}}]}]}}
        provision.kube.side_effect = [json.dumps({"items": [cluster]}), json.dumps({"items": []})]
        with self.assertRaisesRegex(ProvisionError, '"platformPolicyMissing": 1'):
            handoff.check_target_network(provision, PRIMARY, "worker-pod")
        self.assertEqual(2, provision.kube.call_count)
        overridden = {"metadata": {"name": "incident"}, "spec": {"policyTypes": ["Ingress"],
                      "podSelector": {"matchLabels": {"cnpg.io/cluster": "current"}}, "ingress": []}}
        provision.kube.side_effect = [json.dumps({"items": [cluster]}), json.dumps({"items": [policy, overridden]})]
        self.assertEqual(1, handoff.check_target_network(provision, PRIMARY, "worker-pod", observe_only=True)
                         ["networkPolicyCounts"]["externalIngress"])
        services = json.dumps({"items": [{"metadata": {"name": "stable"}, "spec": {
            "selector": {"cnpg.io/cluster": "current"}, "clusterIP": "10.11.12.13",
            "ports": [{"port": 5432, "protocol": "TCP"}],
        }}]})
        admitted = [json.dumps({"items": [cluster]}), json.dumps({"items": [policy]}), services]
        overridden["metadata"]["annotations"] = {"meta.helm.sh/release-name": "fixture-release"}
        provision.kube.side_effect = [json.dumps({"items": [cluster]}), json.dumps({"items": [policy, overridden]}),
                                      services, "numeric_uid\nno_response\nno_response", services,
                                      "local_user\naccepting\naccepting"]
        diagnostic = handoff.check_target_network(provision, PRIMARY, "worker-pod", observe_only=True,
                                                   legacy_pods=APIS[:1])["externalPolicyProbes"][0]
        self.assertEqual(["helm"], diagnostic["policyWriters"])
        self.assertEqual("no_response", diagnostic["worker"]["dnsProbe"])
        self.assertEqual("accepting", diagnostic["api"][0]["dnsProbe"])
        self.assertEqual("unverified", diagnostic["parity"])
        provision.kube.side_effect = [*admitted, "numeric_uid\naccepting\naccepting"]
        evidence = handoff.check_target_network(provision, PRIMARY, "worker-pod")
        self.assertEqual((1, 1), (evidence["managedPostgresPolicies"], evidence["workerReachabilityProbes"]))
        self.assertEqual({"service": "bound", "workerIdentity": "numeric_uid", "dnsProbe": "accepting",
                          "clusterIPProbe": "accepting"}, evidence["networkProbe"])
        provision.kube.assert_called_with("exec", "worker-pod", "-c", "database-import-worker", "--", "/bin/sh",
                                         "-c", handoff.PROBE_SCRIPT, "probe", "stable.fg-tenant.svc.cluster.local", "10.11.12.13")
        provision.kube.side_effect = [*admitted, "numeric_uid\nno_response\naccepting"]
        self.assertEqual({"service": "bound", "workerIdentity": "numeric_uid", "dnsProbe": "no_response",
                          "clusterIPProbe": "accepting"},
                         handoff.check_target_network(provision, PRIMARY, "worker-pod", observe_only=True)["networkProbe"])
        provision.kube.side_effect = [*admitted, "numeric_uid\nno_response\naccepting"]
        with self.assertRaisesRegex(ProvisionError, "reachability check failed"):
            handoff.check_target_network(provision, PRIMARY, "worker-pod")

    @patch.object(handoff, "probe_target")
    @patch.object(handoff, "active_database_targets")
    def test_all_external_targets_require_equivalent_access(self, targets, probe):
        owned = {"namespace": "fg-tenant", "cluster": "current", "endpoint": "stable", "id": "db",
                 "tenant": "tenant", "project": "project", "ownerApp": "app"}
        targets.return_value = [owned, {**owned, "cluster": "external-a"}, {**owned, "cluster": "external-b"}]
        labels = {"app.kubernetes.io/managed-by": "fugue", "fugue.pro/backing-service-id": "db",
                  "fugue.pro/tenant-id": "tenant", "fugue.pro/project-id": "project", "fugue.pro/owner-app-id": "app"}
        provision = Mock(config={"namespace": "fugue-system"})
        workloads = {"items": [{"metadata": {"name": item["cluster"], "labels": labels},
                                "status": {"readyInstances": 1}} for item in targets.return_value]}
        policies = {"items": [
            {"metadata": {"name": "fugue-pg-ingress-current", "labels": {"network.fugue.dev/postgres-service-id": "db"}},
             "spec": {"podSelector": {"matchLabels": {"cnpg.io/cluster": "current"}}, "policyTypes": ["Ingress"],
                      "ingress": [{"ports": [{"port": 5432, "protocol": "TCP"}], "from": [{
                          "namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": "fugue-system"}},
                          "podSelector": {"matchLabels": handoff.WORKER_LABELS}}]}]}},
            *[{"metadata": {"name": item["cluster"]}, "spec": {"podSelector": {"matchLabels": {
                "cnpg.io/cluster": item["cluster"]}}, "policyTypes": ["Ingress"]}} for item in targets.return_value[1:]],
        ]}
        provision.kube.side_effect = lambda *args: json.dumps(workloads if args[-1].endswith("/clusters") else policies)
        accepting = {"service": "bound", "dnsProbe": "accepting", "clusterIPProbe": "accepting"}
        denied = {"service": "bound", "dnsProbe": "no_response", "clusterIPProbe": "no_response"}
        probe.side_effect = [accepting, denied, denied, denied, accepting, accepting, accepting]
        report = handoff.check_target_network(provision, PRIMARY, "worker-pod", legacy_pods=APIS)
        self.assertEqual({"reachable": 1, "unreachable": 1, "unverified": 0}, report["externalPolicyParity"])
        probe.side_effect = [accepting, denied, denied, denied, accepting, accepting, denied]
        with self.assertRaisesRegex(ProvisionError, "reachability check failed"):
            handoff.check_target_network(provision, PRIMARY, "worker-pod", legacy_pods=APIS)

    @patch.object(handoff.time, "time", return_value=106)
    @patch.object(handoff, "read_active_boundary", return_value=ACTIVE)
    @patch.object(handoff, "checked_rollback", return_value=ROLLBACK)
    @patch.object(handoff, "verify_workload", return_value=("deployment", 1, [("worker-pod", "worker-uid")]))
    def test_requires_the_exact_active_worker_to_poll_after_transfer(self, _live, _rollback, _active, _clock):
        provision = Mock()
        provision.find_primary.return_value = PRIMARY
        with patch.object(handoff, "read_worker_metrics", return_value=handoff.ACTIVE_METRICS | {f"{QUEUE_POLL_METRIC} 99"}):
            with self.assertRaisesRegex(ProvisionError, "no fresh active worker poll"):
                handoff.wait_for_active_poll(provision, WORKER, PRIMARY, ACTIVE, attempts=1)
        with patch.object(handoff, "read_worker_metrics", return_value=handoff.ACTIVE_METRICS | {f"{QUEUE_POLL_METRIC} 104"}):
            evidence = handoff.wait_for_active_poll(provision, WORKER, PRIMARY, ACTIVE, attempts=1)
        self.assertEqual((True, "worker-uid", 104),
                         (evidence["writerTransferred"], evidence["workerPodUID"], evidence["lastQueuePoll"]))

    @patch.object(handoff, "read_active_boundary", return_value=ACTIVE)
    @patch.object(handoff, "checked_rollback", return_value=ROLLBACK)
    @patch.object(handoff, "observe_runtimes", return_value={"api": {"live": {"pods": APIS}, "rollback": {}}})
    @patch.object(handoff, "observe_registry_gc", return_value={"present": False})
    @patch.object(handoff, "check_runtime_boundaries")
    @patch.object(handoff, "check_controller_network_rollback")
    @patch.object(handoff, "check_target_network", return_value={"workerReachabilityProbes": 1})
    @patch.object(handoff, "wait_for_active_poll", return_value={**ACTIVE, "workerPod": "worker-pod"})
    def test_retry_confirms_worker_without_reapplying_the_sql(self, _poll, target, _controller, _boundaries, _registry, _live, _rollback, _active):
        provision = Mock()
        provision.find_primary.return_value = PRIMARY
        receipt = Mock()
        self.assertEqual({**ACTIVE, "workerPod": "worker-pod", "workerReachabilityProbes": 1},
                         handoff.apply(provision, WORKER, FLOOR, ROLLBACK[0], FLOOR, record_boundary=receipt))
        provision.sql.assert_not_called()
        target.assert_called_once_with(provision, PRIMARY, "worker-pod", legacy_pods=APIS)
        receipt.write_text.assert_called_once()


if __name__ == "__main__":
    unittest.main()
