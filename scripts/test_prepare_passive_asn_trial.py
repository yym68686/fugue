from copy import deepcopy
import json
from unittest import TestCase
from unittest.mock import Mock, call, patch

from scripts import prepare_passive_asn_trial as trial
from scripts import test_prepare_passive_asn_comparison_issuer as issuer_fixtures
from scripts import test_verify_passive_asn_comparison as stage_fixtures
from scripts.provision_observation_worker_database import ProvisionError


class TrialInputTest(TestCase):
    def setUp(self):
        self.issuer_revision, self.prev_revision = "5" * 40, "6" * 40
        self.stage = stage_fixtures.StagedComparisonTest()
        self.stage.setUp()
        server = issuer_fixtures.ComparisonIssuerTest()
        server.setUp()
        self.backends, self.helper = server.backends, self.stage.args["helper_image"]
        options = self.stage.args
        admission = self.stage.admission
        release = options["release"]
        bound = trial.verify.binding.binding_release(release, admission)
        worker_revision = options["revision"]
        self.worker_receipt = self.receipt("worker", worker_revision, "sha256:" + "7" * 64)
        self.compare = {"schema": "fugue.passive-asn-comparison-binding/v1", "bindingName": trial.worker_binding.SUFFIX + "test", "workerRevision": worker_revision, "workerImage": self.worker_receipt["immutableRef"], "stageRun": "1234567", "stageAttempt": "1"}
        # Use a full synthetic issuer/Worker template; separately exercise
        # Git/history replay through the issuer renderer's own tests.
        previous = server.render()
        active = trial.server_binding.resource_index(previous)["ConfigMap", trial.server_binding.mounted_binding(previous)]
        payload = json.loads(active["data"]["bindings.json"])
        payload["bindings"][0] = trial.issuer.binding_map(bound)["bindings"][0]
        active["data"]["bindings.json"] = json.dumps(payload)
        manifest = trial.worker_binding.render(previous, bound, self.backends, name=self.compare["bindingName"], image=self.compare["workerImage"])
        intent = {"component": "observation-identity", "expectedPreviousPresent": True, "expectedPreviousManifestSha": self.prev_revision, "expectedPreviousConfigSha": self.prev_revision, "expectedPreviousOciRevision": self.prev_revision, "expectedPreviousImageDigest": "sha256:" + "e" * 64, "generation": 6, "rollback": "previous-git-lkg"}
        db_fixture = {"schema": "fugue.observation-worker-database/v1", "namespace": trial.gate.NAMESPACE, "cluster": "test-db", "clusterUID": "00000000-0000-0000-0000-000000000012", "systemID": "1234567890123456789", "database": "test_db", "role": "fugue_observation_test", "secret": "test-secret"}
        self.release_files, w = trial.issuer.BASE, trial.WORKER
        self.current = {self.release_files / k: v for k, v in {"enrollment-observation.json": release, "enrollment-network.json": server.network, "worker-binding-v2.json": admission, "backend-admission.json": {"fixture": self.backends}, "resources.json": manifest, "intent.json": intent, trial.worker_binding.DECLARATION: self.compare}.items()}
        self.current.update({w / k: v for k, v in {"resources.json": options["comparison_manifest"], "intent.json": {}, "database.json": db_fixture, "enrollment-only.json": {"issuerImage": self.helper}, "comparison-stage.json": {"attempt": 1, "dnsNodes": ["test-dns"]}}.items()})
        self.versions = {(worker_revision if p.parent == w else self.issuer_revision, p): v for p, v in self.current.items()}
        self.versions[self.prev_revision, self.release_files / "resources.json"] = previous
        self.versions[release["worker"]["revision"], w / "resources.json"] = options["standby_manifest"]
        self.versions[admission["workerRevision"], w / "resources.json"] = options["enrolled_manifest"]
        self.worker_stage = {"owner": "api", "revision": worker_revision, "image": self.compare["workerImage"], "rollbackRevision": admission["workerRevision"], "rollbackImage": admission["workerImage"], "continuousCredentialRenewal": "not_checked", "credentialUsable": False, "comparisonRead": False, "checkpointWrite": False, "podUID": "d1c9a9a1-eb64-419c-9925-8ab27cb39382", "generation": 3}
        self.issuer_receipt = self.receipt("identity", self.issuer_revision, "sha256:" + "a" * 64)
        replay = patch.object(trial.server_binding, "read_predecessor", return_value=(self.backends, self.helper))
        replay.start()
        self.addCleanup(replay.stop)

    @staticmethod
    def receipt(component, revision, digest):
        name = "observation-" + component
        repository = "ghcr.io/yym68686/fugue-" + name
        return {"apiVersion": "release.fugue.dev/v2", "kind": "ImmutableComponentArtifactReceipt", "component": name, "repository": repository, "topDigest": digest, "immutableRef": repository + "@" + digest, "sourceSha": revision, "configSha": revision, "ociRevision": revision}

    def read_exact(self, path):
        return deepcopy(self.current[path])

    def git_json(self, revision, path):
        return deepcopy(self.versions[revision, path])

    def prepare(self, **changes):
        inputs = {"issuer_revision": self.issuer_revision, "issuer_receipt": self.issuer_receipt, "worker_stage": self.worker_stage, "read": self.read_exact, "git_json": self.git_json}
        with patch.object(trial, "verified_artifact", return_value=self.worker_receipt) as receipt:
            result = trial.prepare(**(inputs | changes))
        receipt.assert_called_once_with(result.provision, "observation-worker", self.worker_receipt["configSha"], self.worker_receipt["immutableRef"])
        return result

    def test_trial_rejects_unavailable_or_changed_installed_worker(self):
        with patch.object(trial, "verified_artifact", side_effect=ProvisionError("unsettled monitor")):
            with self.assertRaisesRegex(ProvisionError, "unsettled monitor"):
                trial.prepare(issuer_revision=self.issuer_revision, issuer_receipt=self.issuer_receipt,
                              worker_stage=self.worker_stage, read=self.read_exact, git_json=self.git_json)
        self.worker_receipt = {**self.worker_receipt, "immutableRef": "registry.example/test@sha256:" + "9" * 64}
        with self.assertRaises(ProvisionError):
            self.prepare()

    def test_matches_git_contract_and_refuses_drift_before_a_cluster_read(self):
        assembled = self.prepare()
        self.assertEqual(assembled.worker["image"], self.compare["workerImage"])
        self.assertEqual(assembled.incumbent["image"], self.worker_stage["rollbackImage"])
        self.assertEqual(assembled.issuer_target["revision"], self.issuer_revision)
        self.assertEqual(assembled.issuer_predecessor["revision"], self.prev_revision)
        self.assertEqual({binding["role"] for binding, _ in assembled.backends}, {"front", "dns"})
        for path in (trial.WORKER / "database.json", self.release_files / "resources.json", self.release_files / "intent.json"):
            def read(candidate):
                result = self.read_exact(candidate)
                return {**result, "unexpected": True} if candidate == path else result

            with self.subTest(path=path), self.assertRaisesRegex(ProvisionError, "inputs differ"):
                self.prepare(read=read)
        with self.assertRaisesRegex(ProvisionError, "no-grant"):
            self.prepare(worker_stage={**self.worker_stage, "comparisonRead": True})

    def test_only_attempt_metadata_may_advance_for_an_installed_worker(self):
        path = trial.WORKER / "comparison-stage.json"
        self.current[path] = {**self.current[path], "attempt": 2}
        self.prepare()
        self.current[path]["dnsNodes"] = ["other-node"]
        with self.assertRaisesRegex(ProvisionError, "inputs changed"):
            self.prepare()

    def test_rejects_exact_but_superseded_receipt_with_no_comparison_binding(self):
        assembled = self.prepare()
        prev = assembled.issuer_predecessor["revision"]
        receipt = self.receipt("identity", prev, assembled.issuer_predecessor["image"].split("@", 1)[1])
        with self.assertRaisesRegex(ProvisionError, "issuer inputs differ"):
            self.prepare(issuer_revision=prev, issuer_receipt=receipt)

    def test_refuses_receipt_for_a_different_binding_even_if_git_matches(self):
        path = self.release_files / "resources.json"
        previous = self.versions[self.prev_revision, path]
        self.current[path] = self.versions[self.issuer_revision, path] = previous
        with self.assertRaisesRegex(ProvisionError, "exact Worker and enrollment-only rollback"):
            self.prepare()


class StandbyProofTest(TestCase):
    def setUp(self):
        self.provision = Mock()
        self.provision.find_primary.return_value = ("primary", "database")
        self.provision.get.return_value = None
        self.identity = (("deployment", 3, (("worker", "pod-uid"),)), {"worker": ("container", 0, "start")})
        self.fleet = {role: (trial.serving.ServingPod(role + "-svc", "1", role + "-pod", "2", (), role + "-uid"),)
                      for role in ("front", "dns")}
        self.active = [({"name": role, "role": role, "uid": role + "-uid"}, {}) for role in self.fleet]
        self.bindings = self.active + [({"name": "retired", "role": "dns", "uid": "old"}, {})]
        observations = {role: {"daemonSetUID": role + "-uid", "podUIDs": [role + "-pod"]} for role in self.fleet}
        self.proof = trial.TrialPreflight(self.provision, issuer_target={"revision": "issue-new"}, issuer_predecessor={}, issuer_manifest={}, issuer_rollback={}, network={}, admission={}, original={}, release={}, worker={"revision": "worker-sha"}, incumbent={}, helper="", template={}, rollback_template={}, dns_nodes=(), backends=self.bindings, backend_helper="", clock=lambda: 222)
        self.proof.issuer_identity = Mock(return_value={"issuerGeneration": 9})
        self.proof.ready_fleet = Mock(return_value=(201, self.fleet))
        self.proof.worker_identity = Mock(return_value=self.identity)
        self.inventory = Mock()
        self.admission_observation = patch.object(trial.serving, "observe_admission_gap", return_value={"daemonSet": "edge-daemon", "daemonSetUID": "deployment-uid", "pod": "edge-pod", "podUID": "serving-pod-uid", "image": "registry.example/edge@sha256:" + "a" * 64})
        self.observe_admission_gap = self.admission_observation.start()
        self.addCleanup(self.admission_observation.stop)
        patches = (patch.object(trial.server_binding, "observe_backends", return_value=observations), patch.object(trial.verify, "observe_denied_current", side_effect=self.denied), patch.object(trial.verify, "require_closed_trial_acl"),)
        self.observe_backends, self.observe_denied, self.check_acl = (mock.start() for mock in patches)
        for mock in patches:
            self.addCleanup(mock.stop)

    def denied(self, *args, check_inventory_denied, expect_usable, clock):
        self.assertTrue(expect_usable)
        self.assertEqual(clock(), 222)
        check_inventory_denied()
        return {"credentialUsable": True, "checkedAt": 210, "owner": "api", "revision": "worker-sha", "podUID": "pod-uid", "generation": 3}

    def test_records_skip_and_current_evidence_without_granting_reads(self):
        identity, proof = self.proof.observe_standby(self.inventory)
        self.assertEqual(identity, self.identity)
        self.assertEqual(proof, {"owner": "api", "credentialUsable": True, "checkedAt": 210, "referenceAt": 201, "fronts": 1, "dns": 1, "issuerRevision": "issue-new", "revision": "worker-sha", "podUID": "pod-uid", "generation": 3, "comparisonRead": False, "checkpointWrite": False, "continuousRenewalObservation": "skipped", "trialCustody": "idle"})
        self.inventory.verify.assert_called_once_with(enabled=False)
        self.inventory.grant.assert_not_called()
        self.check_acl.assert_called_once_with(self.provision, ("primary", "database"))
        self.provision.sql.assert_not_called()

    def test_dormant_registration_is_not_a_runtime_requirement(self):
        self.proof.observe_standby(self.inventory)
        self.assertEqual(self.observe_backends.call_count, 2)
        for call in self.observe_backends.call_args_list:
            self.assertEqual(call.args[2], self.active)

    def test_missing_or_duplicate_selected_binding_refuses_trial(self):
        for entries in (self.bindings[1:], self.bindings + self.active[:1]):
            self.proof.backends = entries
            with self.assertRaisesRegex(ProvisionError, "missing or ambiguous"):
                self.proof.observe_standby(self.inventory)
        self.observe_backends.assert_not_called()
        self.inventory.grant.assert_not_called()

    def test_backend_observation_must_still_contain_the_selected_pod(self):
        for drift in ({"podUIDs": ["new-pod"]}, {"daemonSetUID": "different"}):
            with patch.dict(self.observe_backends.return_value["dns"], drift):
                with self.assertRaisesRegex(ProvisionError, "diagnostic identities changed"):
                    self.proof.observe_standby(self.inventory)
        self.inventory.grant.assert_not_called()

    def test_existing_journal_blocks_preflight_even_if_grants_are_denied(self):
        for checks in ([{}], [None, {}], [None, None, {}]):
            with self.subTest(checks=checks), self.assertRaisesRegex(ProvisionError, "trial journal requires recovery"):
                self.provision.get.side_effect = checks
                self.proof.observe_standby(self.inventory)
            self.provision.get.assert_called_with("configmap", trial.trial_journal.NAME, optional=True)
        self.inventory.grant.assert_not_called()

    def test_custody_preflight_rejects_primary_replacement_before_receipt(self):
        self.provision.find_primary.side_effect = [("primary", "old"), ("primary", "new")]
        with self.assertRaisesRegex(ProvisionError, "primary changed during trial custody"):
            self.proof.observe_standby(self.inventory)
        self.observe_denied.assert_not_called()

    def test_refuses_incomplete_fleet_before_touching_worker(self):
        self.proof.ready_fleet.side_effect = ProvisionError("no uniquely admitted backend")
        record = Mock()
        with self.assertRaisesRegex(ProvisionError, "no uniquely admitted"):
            self.proof.observe_standby(self.inventory, record_blocked_standby=record)
        self.observe_denied.assert_not_called()
        self.inventory.verify.assert_not_called()
        record.assert_not_called()

    def test_admission_gap_can_record_current_denied_worker_but_cannot_pass_trial(self):
        target = trial.serving.Target("front", "front-transport", "svc-uid", "", "edge-node")
        gap = trial.serving.AdmissionGap("missing serving diagnostic admission", [(target, "no admission")])
        self.proof.ready_fleet.side_effect = gap
        record = Mock()
        with self.assertRaises(trial.serving.AdmissionGap) as error:
            self.proof.observe_standby(self.inventory, record_blocked_standby=record)
        self.assertIs(error.exception, gap)
        record.assert_called_once_with({
            "schema": "fugue.passive-asn-blocked-standby/v1", "fleetVerified": False, "trialReady": False,
            "owner": "api", "credentialUsable": True, "checkedAt": 210, "revision": "worker-sha",
            "podUID": "pod-uid", "generation": 3, "issuerRevision": "issue-new",
            "comparisonRead": False, "checkpointWrite": False, "continuousRenewalObservation": "skipped",
            "servingAdmissionGaps": [{"role": "front", "service": "front-transport", "reason": "no admission", "daemonSet": "edge-daemon", "daemonSetUID": "deployment-uid", "pod": "edge-pod", "podUID": "serving-pod-uid", "image": "registry.example/edge@sha256:" + "a" * 64}],
        })
        self.assertEqual(self.observe_admission_gap.call_args_list, [call(self.provision, target)] * 2)
        self.inventory.verify.assert_called_once_with(enabled=False)
        self.inventory.grant.assert_not_called()
        self.observe_backends.assert_not_called()
        self.provision.sql.assert_not_called()

    def test_changing_backends_do_not_hide_other_admission_gaps(self):
        front = trial.serving.Target("front", "front-transport", "front-svc", "", "edge-node")
        dns = trial.serving.Target("dns", "dns-transport", "dns-svc", "", "dns-node")
        self.observe_admission_gap.side_effect = ({"podUID": "before"}, {"podUID": "after"}, {"podUID": "unchanged"}, {"podUID": "unchanged"},)
        self.assertEqual(self.proof.observe_admission_gaps([(front, "no admission"), (dns, "no admission")]), [{"role": "front", "service": "front-transport", "reason": "no admission", "observationError": "selected backend changed during observation"}, {"role": "dns", "service": "dns-transport", "reason": "no admission", "podUID": "unchanged"}])

    def test_admission_gap_emits_no_worker_evidence_if_identity_or_credential_changes(self):
        self.proof.ready_fleet.side_effect = trial.serving.AdmissionGap("missing serving diagnostic admission")
        record = Mock()
        self.proof.issuer_identity.side_effect = ({"generation": 9}, {"generation": 10})
        with self.assertRaisesRegex(ProvisionError, "admission; independent Worker observation refused.*issuer or Worker changed"):
            self.proof.observe_standby(self.inventory, record_blocked_standby=record)
        record.assert_not_called()

        self.proof.issuer_identity.side_effect = None
        self.observe_denied.side_effect = ProvisionError("point-in-time credential unavailable")
        with self.assertRaisesRegex(ProvisionError, "admission; independent Worker observation refused.*credential unavailable"):
            self.proof.observe_standby(self.inventory, record_blocked_standby=record)
        record.assert_not_called()

    def test_equal_counts_do_not_allow_a_different_serving_pod(self):
        replacement = deepcopy(self.fleet)
        replacement["front"] = (("svc1", "front2"),)
        self.proof.ready_fleet.side_effect = ((201, self.fleet), (202, replacement))
        with self.assertRaisesRegex(ProvisionError, "serving fleet or Worker changed"):
            self.proof.observe_standby(self.inventory)

    def test_refuses_worker_replacement_and_issuer_drift(self):
        self.proof.worker_identity.side_effect = (self.identity, None)
        with self.assertRaisesRegex(ProvisionError, "fleet or Worker changed"):
            self.proof.observe_standby(self.inventory)
        self.proof.worker_identity.side_effect = None
        self.proof.issuer_identity.side_effect = ({"generation": 9}, {"generation": 10})
        with self.assertRaisesRegex(ProvisionError, "inputs changed"):
            self.proof.observe_standby(self.inventory)

    def exercise_comparison(self):
        journal = Mock()
        match = {"classification": "matched"}

        def enact(provision, inventory, *, prove_standby, worker_identity, observe_match, journal, clock):
            self.assertIs(provision, self.provision)
            self.assertIs(inventory, self.inventory)
            self.assertEqual(prove_standby(), self.identity)
            self.assertEqual(worker_identity(), self.identity)
            return Mock(run=lambda: observe_match(220))

        def metrics(provision, template, worker_release, worker, helper, check_floor, *, backends, approved_dns_nodes,
                    started_after, observe_serving, clock):
            self.assertEqual(started_after, 220)
            self.assertEqual(clock(), 222)
            # New classifier reference is allowed; a different serving Pod is not.
            self.assertEqual(observe_serving(provision, "primary", 221, backends, approved_dns_nodes=approved_dns_nodes), self.fleet)
            return match

        with patch.object(trial.comparison, "ComparisonTrial", side_effect=enact) as executor, \
             patch.object(trial.verify, "observe_current", side_effect=metrics):
            self.assertEqual(self.proof.run_comparison(self.inventory, journal), match)
            self.assertIs(executor.call_args.kwargs["journal"], journal)

    def test_comparison_requires_the_same_preflight_fleet(self):
        with patch.object(trial.serving, "discover", return_value=self.fleet):
            self.exercise_comparison()
        replacement = {**self.fleet, "front": (("svc1", "replacement-pod"),)}
        with patch.object(trial.serving, "discover", return_value=replacement):
            with self.assertRaisesRegex(ProvisionError, "changed since the denied standby check"):
                self.exercise_comparison()

    def test_comparison_refuses_an_issuer_or_backend_change_after_match(self):
        issuer = self.proof.issuer_identity.return_value
        backends = self.observe_backends.return_value
        with patch.object(trial.serving, "discover", return_value=self.fleet):
            self.proof.issuer_identity.side_effect = (issuer, issuer, {"issuerGeneration": 10})
            with self.assertRaisesRegex(ProvisionError, "diagnostic identities changed"):
                self.exercise_comparison()
            self.proof.issuer_identity.side_effect = None
            self.observe_backends.side_effect = (backends, backends, {})
            with self.assertRaisesRegex(ProvisionError, "diagnostic identities changed"):
                self.exercise_comparison()

    def test_point_credential_proof_must_name_the_verified_worker(self):
        for changes in ({"owner": "worker"}, {"generation": 4}, {"podUID": "new-pod"}, {"revision": "new-image"}):
            with self.subTest(changes=changes), self.assertRaisesRegex(ProvisionError, "verified standby"):
                self.observe_denied.side_effect = lambda *args, **kwargs: self.denied(*args, **kwargs) | changes
                self.proof.observe_standby(self.inventory)
        self.observe_denied.side_effect = self.denied
        self.proof.worker_identity.side_effect = (self.identity, self.identity, None)
        with self.assertRaisesRegex(ProvisionError, "verified standby"):
            self.proof.observe_standby(self.inventory)
