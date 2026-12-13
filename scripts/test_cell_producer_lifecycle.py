import copy
import json
import unittest
from unittest.mock import Mock, patch

from scripts import cell_producer_lifecycle as life
from scripts import reconfigure_cell_producer as cli
from scripts.test_reconfigure_cell_producer import fixture, Ledger
from scripts.test_retire_edge_workloads import Cluster, sample_config


class LifecycleTest(unittest.TestCase):
    def setUp(self):
        c, previous = fixture()
        self.config = c
        previous.update(mode="serving", publication_role="cell-dns", input_source="verified-global-dns",
                        serving={"canary_rule_ref": "cohort=all"}, dns_source={"producer_policy": {}})
        c["policy"] = dict(previous, mode="paused", generation="pause")
        c["retired_workloads"] = [{"kind": "Deployment", "name": "candidate", "uid": "candidate-id", "generation": 3}]
        pre = c["precondition"]
        pre["operation"] = "pause_cell"
        pre["previous_policy"]["content_hash"] = life.digest(previous)
        self.api = Ledger(c, previous)
        self.full = self.api.authorities["release_set", "authority-cell:cell-a", "full"]
        self.full["artifact"].update(metadata={"producer_policy_release_id": "old-release"},
                                    content={"publication_role": "cell-dns", "consumer_topology": {
                                        "authority_cell_id": "cell-a", "publication_role": "cell-dns",
                                        "dns_node_ids": ["node-a"], "edge_node_ids": []}})
        self.full["release"].update(released_by_type="bootstrap", released_by_id="platform-config-producer",
                                    verification_state="verified", verified_lkg_generation="baseline",
                                    released_at="2026-01-01T00:00:00Z", version=2)
        self.gray = copy.deepcopy(self.full)
        self.gray["release"].update(release_channel="gray", id="gray-release", verification_state="failed")
        self.api.authorities["release_set", "authority-cell:cell-a", "gray"] = self.gray
        self.pin()
        agent = copy.deepcopy(self.full)
        agent["artifact"].update(id="agent", artifact_kind="policy_snapshot", scope_key=life.AGENT_SCOPE,
                                 content={"topology_intent_artifact_id": "topology", "topology_intent_digest": "digest"})
        agent["release"].update(id="agent-release", artifact_id="agent", artifact_kind="policy_snapshot", scope_key=life.AGENT_SCOPE)
        self.api.authorities["policy_snapshot", life.AGENT_SCOPE, "full"] = agent
        self.topology = {"authority_cells": [{"id": "cell-other"}], "edges": []}
        self.api.artifacts["topology"] = {"id": "topology", "generation": "topology-v1", "content_hash": "digest", "status": "validated",
                                          "artifact_kind": "platform_intent", "scope_key": "global",
                                          "content": {"generation": "topology-v1", "edge_topology": self.topology}}
        self.cluster = Cluster()
        self.target = self.cluster.workloads["candidate"]
        self.target["spec"]["replicas"] = 0
        self.target["spec"]["template"]["spec"] = {
            "nodeSelector": {"kubernetes.io/hostname": "node-a"},
            "containers": [{"name": "server", "image": "example.test/server@sha256:" + "a" * 64,
                            "env": [{"name": "FUGUE_PLATFORM_ARTIFACT_SCOPE",
                                     "value": "authority-cell:cell-a"}]}]}
        self.cluster.resources.update(deployments=[self.target], daemonsets=[])
        self.save = Mock()
        policy = patch.object(life, "RETIREMENT")
        policy.start().read_text.return_value = json.dumps(sample_config())
        self.addCleanup(policy.stop)

    def pin(self):
        pins = {"full": life.traffic_pin(self.full), "gray": life.traffic_pin(self.gray)}
        self.config["precondition"]["verification_evidence_hash"] = life.digest(pins)

    def publish(self):
        cli.validate(self.config)
        return life.publish(self.config, self.api, self.save, kube=self.cluster.kube)

    def test_pause_preserves_expired_lkg_failed_gray_and_unavailable_source(self):
        self.api.lkg["expires_at"] = "2020-01-01T00:00:00Z"
        result = self.publish()
        self.assertEqual(result["mode"], "paused")
        self.assertEqual(result["traffic"]["gray"]["verification_state"], "failed")
        self.assertFalse(result["serving_publication_authorized"])
        self.assertFalse(result["serving_publication_changed"])
        self.assertEqual(self.cluster.writes, [])
        self.assertEqual(self.api.release_bodies[0]["release_channel"], "shadow")

    def test_lost_response_confirms_the_exact_transaction_without_republishing(self):
        self.api.lost_response = True
        with self.assertRaisesRegex(RuntimeError, "response lost"):
            self.publish()
        self.publish()
        self.assertEqual(len(self.api.release_bodies), 1)
        current = self.api.authorities["policy_snapshot", "platform-config-producer:cell-a", "shadow"]
        with patch.dict(current["release"], idempotency_key="unrelated"), self.assertRaisesRegex(ValueError, "exact current"):
            self.publish()
        with patch.dict(self.target["spec"], replicas=1), self.assertRaisesRegex(ValueError, "unverified"):
            self.publish()
        self.assertEqual(len(self.api.release_bodies), 1)
        self.assertEqual(sum(path == "/v1/admin/artifacts" for path, _ in self.api.writes), 1)

    def test_mutated_authority_and_non_mode_changes_block_before_writes(self):
        for target, changes in [(self.config["policy"], {"interval_seconds": 300}),
                                (self.full["release"], {"version": 3}),
                                (self.gray["release"], {"fencing_token": 45}),
                                (self.target["metadata"], {"generation": 4}),
                                (self.target["metadata"], {"uid": "replacement"}),
                                (self.target["spec"], {"replicas": 1}),
                                (self.topology, {"authority_cells": [{"id": "cell-a"}]})]:
            with self.subTest(changes=changes), patch.dict(target, changes), self.assertRaises(ValueError):
                self.publish()
        self.assertEqual(self.api.writes, [])

    def test_pending_gray_cannot_be_hidden_by_an_updated_digest(self):
        self.gray["release"]["verification_state"] = "serving_unverified"
        self.pin()
        with self.assertRaisesRegex(ValueError, "unresolved"):
            self.publish()
        self.assertEqual(self.api.writes, [])

    def test_unreachable_node_and_residual_pod_block(self):
        with patch.dict(self.cluster.resources["nodes"][0]["status"]["conditions"][0], status="Unknown"):
            with self.assertRaisesRegex(ValueError, "unknown"):
                self.publish()
        self.cluster.add_pod()
        with self.assertRaisesRegex(ValueError, "retirement unverified"):
            self.publish()
        self.assertEqual(self.api.writes, [])

    def test_unowned_subscription_and_missing_member_block(self):
        with patch.dict(self.cluster.resources, pods=[{"metadata": {"uid": "stray"},
                                                      "spec": self.target["spec"]["template"]["spec"]}]):
            with self.assertRaisesRegex(ValueError, "scoped Pod"):
                self.publish()
        self.cluster.resources["deployments"] = []
        with self.assertRaisesRegex(ValueError, "every declared consumer"):
            self.publish()
        self.assertEqual(self.api.writes, [])

    def test_ambiguous_retirement_and_mixed_membership_cannot_authorize_pause(self):
        rows = self.config["retired_workloads"]
        rows.append(dict(rows[0], name="second"))
        with self.assertRaisesRegex(ValueError, "duplicate workload UID"):
            self.publish()
        rows.pop()
        for publication in (self.full, self.gray):
            publication["artifact"]["content"]["consumer_topology"]["edge_node_ids"] = ["node-b"]
        with self.assertRaisesRegex(ValueError, "unexpected or duplicate"):
            self.publish()
        self.assertFalse(self.api.writes)

    def test_revision_drift_during_preparation_prevents_release(self):
        self.save.side_effect = lambda _: self.target["metadata"].update(resourceVersion="11")
        with self.assertRaisesRegex(ValueError, "before release"):
            self.publish()
        self.assertFalse(self.api.release_bodies)

    def test_post_release_selection_is_checked_independently(self):
        read = self.cluster.kube
        def observe(*args):
            if self.api.release_bodies:
                self.target["metadata"]["resourceVersion"] = "12"
            return read(*args)
        self.cluster.kube = observe
        with self.assertRaisesRegex(ValueError, "after release"):
            self.publish()
        self.assertEqual(self.save.call_count, 1)

    def test_resume_rechecks_exact_lkg_and_source(self):
        self.publish()
        current = self.api.authorities["policy_snapshot", "platform-config-producer:cell-a", "shadow"]
        del self.config["retired_workloads"]
        self.config["precondition"].update(operation="resume_cell", previous_policy=life.authority_identity(current))
        self.config["policy"].update(mode="serving", generation="resume")
        with patch.dict(self.api.lkg, expires_at="2020-01-01T00:00:00Z"):
            with self.assertRaisesRegex(ValueError, "expired"):
                self.publish()
        with self.assertRaisesRegex(ValueError, "source changed"):
            self.publish()
        self.assertEqual(len(self.api.release_bodies), 1)

    def test_replay_after_resume_reports_traffic_progress_without_releasing_again(self):
        source = copy.deepcopy(self.api.authorities["policy_snapshot", life.AGENT_SCOPE, "full"])
        source["artifact"].update(scope_key="platform-config-producer")
        source["release"].update(scope_key="platform-config-producer", release_channel="shadow")
        self.api.authorities["policy_snapshot", "platform-config-producer", "shadow"] = source
        prev = self.api.authorities["policy_snapshot", "platform-config-producer:cell-a", "shadow"]
        for policy in (prev["artifact"]["content"], self.config["policy"]):
            policy["dns_source"]["producer_policy"] = life.authority_identity(source)
        prev["artifact"]["content_hash"] = life.digest(prev["artifact"]["content"])
        self.config["precondition"]["previous_policy"] = life.authority_identity(prev)
        self.publish()
        paused = self.api.authorities["policy_snapshot", "platform-config-producer:cell-a", "shadow"]
        del self.config["retired_workloads"]
        self.config["precondition"].update(operation="resume_cell", previous_policy=life.authority_identity(paused))
        self.config["policy"].update(mode="serving", generation="resume")
        self.api.lost_response = True
        with self.assertRaisesRegex(RuntimeError, "response lost"):
            self.publish()
        self.gray["release"].update(id="new-gray", fencing_token=4, verification_state="serving_unverified")
        result = self.publish()
        self.assertTrue(result["serving_publication_changed"])
        self.assertEqual(result["traffic_after"]["gray"]["verification_state"], "serving_unverified")
        self.assertEqual(len(self.api.release_bodies), 2)
