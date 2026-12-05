import json
from unittest import TestCase
from unittest.mock import Mock, call, patch

from scripts import test_deploy_passive_asn_enrollment as issuer_fixtures
from scripts import test_verify_observation_worker_enrollment as worker_fixtures
from scripts import test_verify_passive_asn_worker_binding as binding_fixtures
from scripts import verify_passive_asn_comparison as compare
from scripts.provision_observation_worker_database import ProvisionError


def render(rows):
    return "\n".join(f"fugue_passive_asn_shadow_{key} {value}.000000" for key, value in rows.items())


class StagedComparisonTest(TestCase):
    def setUp(self):
        wiring = worker_fixtures.EnrollmentOnlyVerificationTest()
        wiring.setUp()
        issuer = issuer_fixtures.IssuerReleaseCase()
        issuer.setUp()
        self.admission = {**binding_fixtures.WorkerBindingTest.declaration, "continuousRenewalObservation": "skipped"}
        revision = "b" * 40
        image = "ghcr.io/yym68686/fugue-observation-worker@sha256:" + "c" * 64
        repository, digest = image.split("@")
        self.receipt = {"apiVersion": "release.fugue.dev/v2", "kind": "ImmutableComponentArtifactReceipt",
                        "component": "observation-worker", "configSha": revision, "ociRevision": revision,
                        "sourceSha": revision, "repository": repository, "topDigest": digest, "immutableRef": image}
        self.args = dict(standby_manifest=wiring.standby, enrolled_manifest=wiring.rendered,
                         comparison_manifest=compare.enrolled.wiring.prepare_comparison(
                             wiring.standby, wiring.rendered, **wiring.options),
                         release=issuer.release, admission=self.admission, receipt=self.receipt,
                         revision=revision, helper_image=wiring.helper_image, dns_nodes=("dns-a",), expect_usable=True,
                         before={"owner": "api", "worker": {
                             "workerRevision": self.admission["workerRevision"], "workerImage": self.admission["workerImage"],
                             "renewerImage": wiring.helper_image, "deploymentUID": issuer.release["worker"]["workloadUID"],
                             "podUID": self.admission["workerReleasePodUID"], "generation": 5,
                         }})

    @patch.object(compare.enrolled, "observe", return_value={"credentialUsable": True})
    @patch.object(compare, "observe_access", return_value="api")
    @patch.object(compare, "verify_no_inventory")
    def test_preflight_checks_the_predecessor_and_brackets_current_denials(self, inventory, access, worker):
        provision = Mock()
        provision.find_primary.return_value = ("primary", "database")
        fields = ("expectedPreviousConfigSha", "expectedPreviousManifestSha", "expectedPreviousOciRevision")
        intent = {field: self.admission["workerRevision"] for field in fields}
        intent.update(component="observation-worker", expectedPreviousPresent=True, rollback="previous-git-lkg",
                      expectedPreviousImageDigest=self.admission["workerImage"].split("@")[1])
        args = {key: value for key, value in self.args.items() if key not in ("receipt", "revision", "expect_usable", "before")}
        result = compare.preflight_stage(provision, **args, intent=intent)
        self.assertEqual(result["owner"], "api")
        self.assertEqual(result["continuousCredentialRenewal"], "not_checked")
        self.assertEqual(access.call_args_list, [call(provision, ("primary", "database"), enabled=False)] * 2)
        self.assertEqual(inventory.call_count, 2)
        self.assertEqual(worker.call_args.kwargs, {"expect_usable": True})
        for update in ({"expectedPreviousOciRevision": "d" * 40}, {"supersedesFailedConfigSha": "d" * 40},
                       {"expectedPreviousImageDigest": "sha256:" + "d" * 64}):
            with self.subTest(update=update), self.assertRaisesRegex(ProvisionError, "exact enrolled Worker"):
                compare.preflight_stage(provision, **args, intent={**intent, **update})
        provision.find_primary.side_effect = [("primary", "database"), ("primary", "replacement")]
        with self.assertRaisesRegex(ProvisionError, "primary or authority changed"):
            compare.preflight_stage(provision, **args, intent=intent)

    @patch.object(compare.inventory, "verify_permissions")
    @patch.object(compare, "checked_rollback")
    @patch.object(compare, "observe_denied_current")
    def test_stage_checks_exact_rollback_and_denied_inventory(self, observe, rollback, permissions):
        provision = Mock()
        provision.kube.return_value = '{"kind":"SubjectAccessReview","status":{"allowed":false}}'
        rollback.return_value = (self.admission["workerRevision"], self.admission["workerImage"])

        def sample(_, rendered, release, candidate, helper, check_rollback, *, check_inventory_denied, expect_usable):
            self.assertEqual(candidate["image"], self.receipt["immutableRef"])
            self.assertEqual(helper, self.args["helper_image"])
            self.assertTrue(expect_usable)
            check_rollback()
            check_inventory_denied()
            self.assertEqual(permissions.call_args.args[2:], (release["worker"]["accountUID"], ("dns-a",)))
            self.assertFalse(permissions.call_args.kwargs["enabled"])
            review = permissions.call_args.kwargs["review"]
            request = {"kind": "SubjectAccessReview"}
            self.assertFalse(review(request)["status"]["allowed"])
            self.assertEqual(json.loads(provision.kube.call_args.kwargs["body"]), request)
            self.assertEqual(provision.kube.call_args.args, ("create", "-f", "-", "-o", "json"))
            verify = rollback.call_args.kwargs["verify_template"]
            verify(rendered, candidate)
            with self.assertRaises(ProvisionError):
                rollback.call_args.kwargs["verify_lkg_template"](rendered, candidate)
            return {"podUID": "replacement", "owner": "api", "generation": 6}

        observe.side_effect = sample
        result = compare.observe_staged(provision, **self.args)
        self.assertEqual(result["continuousCredentialRenewal"], "not_checked")
        self.assertFalse(result["comparisonRead"])
        self.assertFalse(result["checkpointWrite"])
        rollback.return_value = ("changed", "changed")
        with self.assertRaisesRegex(ProvisionError, "exact enrolled Worker"):
            compare.observe_staged(provision, **self.args)

    @patch.object(compare, "observe_denied_current")
    def test_stage_refuses_mismatched_artifact_template_or_pod(self, observe):
        for update in (
            {"ociRevision": "a" * 40}, {"component": "api"},
            {"immutableRef": self.admission["workerImage"]}, {"configSha": self.admission["workerRevision"]},
            {"sourceSha": "a" * 40}, {"kind": "Fixture"}, {"apiVersion": "release.fugue.dev/v1"},
            {"repository": "registry.example/incorrect"}, {"topDigest": "sha256:" + "a" * 64},
        ):
            with self.subTest(update=update), self.assertRaisesRegex(ProvisionError, "exact Observation Worker build"):
                compare.observe_staged(Mock(), **{**self.args, "receipt": {**self.receipt, **update}})
        with self.assertRaisesRegex(ProvisionError, "isolated inventory projection"):
            compare.observe_staged(Mock(), **{**self.args, "comparison_manifest": self.args["enrolled_manifest"]})
        with self.assertRaisesRegex(ProvisionError, "current preflight evidence"):
            compare.observe_staged(Mock(), **{**self.args, "before": {**self.args["before"], "owner": "worker"}})
        observe.assert_not_called()
        observe.return_value = {"podUID": self.admission["workerReleasePodUID"]}
        with self.assertRaisesRegex(ProvisionError, "did not replace"):
            compare.observe_staged(Mock(), **self.args)
        observe.return_value = {"podUID": "other", "generation": 5}
        with self.assertRaisesRegex(ProvisionError, "did not replace"):
            compare.observe_staged(Mock(), **self.args)


class TrialACLPreflightTest(TestCase):
    def test_reads_the_fence_and_checks_only_the_bound_reader(self):
        provision = Mock(config={"role": "fugue_observation_test"})
        provision.identity_sql.return_value = "SELECT 1;"
        provision.sql.side_effect = ["1\nready", "1\nclosed"]
        compare.require_closed_trial_acl(provision, ("test-primary", "bound-pod"))
        catalog, state = [sql for (_, sql), _ in provision.sql.call_args_list]
        self.assertIn("to_regclass('fugue_passive_asn.comparison_trial_acl')", catalog)
        self.assertIn("reader_role = 'fugue_observation_test' AND NOT closed", state)
        for sql in (catalog, state):
            self.assertIn("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;", sql)
            self.assertIn("SELECT 1;", sql)
            self.assertNotRegex(sql, r"\b(?:GRANT|REVOKE|INSERT|UPDATE|DELETE)\b")

    def test_distinguishes_uninstalled_fence_from_unresolved_trial(self):
        for rows, message, queries in ((["1"], "fence is not installed", 1),
                                       (["1\nready", "1"], "trial ACL requires recovery", 2),
                                       (["1\nready", "closed"], "trial ACL requires recovery", 2)):
            with self.subTest(rows=rows):
                provision = Mock(config={"role": "fugue_observation_test"})
                provision.sql.side_effect = rows
                with self.assertRaisesRegex(ProvisionError, message):
                    compare.require_closed_trial_acl(provision, ("test-primary", "bound-pod"))
                self.assertEqual(provision.sql.call_count, queries)


class ComparisonSnapshotTest(TestCase):
    def setUp(self):
        self.now = 1000
        self.metrics = {
            'status{status="complete"}': 1,
            'classification{status="matched"}': 1,
            "last_complete_timestamp_seconds": 995,
            "reference_timestamp_seconds": 914,
            "credential_checked_timestamp_seconds": 991,
            "credential_usable": 1,
            'backends{role="front",state="expected"}': 2,
            'backends{role="front",state="read"}': 2,
            'backends{role="dns",state="expected"}': 1,
            'backends{role="dns",state="read"}': 1,
            'backends{role="dns",state="wire_verified"}': 1,
            'backends{role="dns",state="asn_verified"}': 0,
        }

    def test_meaningful_comparison_does_not_claim_renewal_or_dns_parity(self):
        result = compare.verify_snapshot(render(self.metrics), self.now, owner="api")
        self.assertEqual(result["classification"], "matched")
        self.assertEqual(result["collectionStartedAt"], 991)
        self.assertEqual(result["dnsReads"], 1)
        self.assertEqual(result["continuousCredentialRenewal"], "not_checked")
        self.assertEqual(result["dnsDecisionParity"], "not_checked")

    def test_trial_requires_a_collection_started_after_the_acknowledged_grant(self):
        raw = render(self.metrics)
        self.assertEqual(compare.verify_snapshot(raw, self.now, owner="api", started_after=990)["collectionStartedAt"], 991)
        for boundary in (991, 994, 1000, True, "990", 0):
            with self.subTest(boundary=boundary), self.assertRaisesRegex(ProvisionError, "after the current access grant"):
                compare.verify_snapshot(raw, self.now, owner="api", started_after=boundary)

    def comparison_seed(self, *snapshots, started_after=990):
        self.elapsed = 0
        self.sleep = Mock(side_effect=lambda seconds: setattr(self, "elapsed", self.elapsed + seconds))
        self.read_metrics = Mock(side_effect=[render(snapshot) for snapshot in snapshots])
        return compare.comparison_seed(self.read_metrics, owner="api", started_after=started_after,
                                       clock=lambda: self.now + self.elapsed,
                                       monotonic=lambda: self.elapsed, sleep=self.sleep)

    def test_trial_polls_past_pre_grant_denial_and_same_second_match(self):
        before = {**self.metrics, 'status{status="complete"}': 0, 'status{status="input_unavailable"}': 1,
                  "credential_checked_timestamp_seconds": 989}
        same_second = {**self.metrics, "credential_checked_timestamp_seconds": 990}
        fresh = self.comparison_seed(before, same_second, self.metrics)
        self.assertEqual(fresh["collectionStartedAt"], 991)
        self.assertEqual(self.sleep.call_count, 2)

    def test_trial_never_retries_a_fresh_mismatch_or_invalid_timestamp(self):
        mismatch = {**self.metrics, 'classification{status="matched"}': 0,
                    'classification{status="decision_mismatch"}': 1}
        invalid = {**self.metrics, "credential_checked_timestamp_seconds": 1001}
        for snapshot, message in ((mismatch, "meaningful comparison"), (invalid, "pass timestamp")):
            with self.subTest(message=message), self.assertRaisesRegex(ProvisionError, message):
                self.comparison_seed(snapshot, self.metrics)
            self.assertEqual(self.read_metrics.call_count, 1)
            self.sleep.assert_not_called()

    def test_trial_does_not_hold_reads_open_waiting_for_renewal(self):
        before = {**self.metrics, "credential_checked_timestamp_seconds": 990}
        tries = compare.POST_GRANT_WAIT_SECONDS // compare.POST_GRANT_POLL_SECONDS
        with self.assertRaisesRegex(ProvisionError, "within 60 seconds"):
            self.comparison_seed(*([before] * tries), self.metrics)
        self.assertEqual(self.elapsed, compare.POST_GRANT_WAIT_SECONDS)
        self.assertEqual(self.read_metrics.call_count, tries)

    def test_cannot_replace_production_coverage_with_a_smaller_successful_comparison(self):
        raw = render(self.metrics)
        compare.verify_snapshot(raw, self.now, owner="api", expected_counts=(2, 1))
        with self.assertRaisesRegex(ProvisionError, "independently observed serving fleet"):
            compare.verify_snapshot(raw, self.now, owner="api", expected_counts=(3, 2))

    def test_refuses_an_incomplete_stale_or_empty_snapshot(self):
        for update in (
            {"reference_timestamp_seconds": 500},
            {"last_complete_timestamp_seconds": 990},
            {"last_complete_timestamp_seconds": 930},
            {"credential_usable": 0},
            {'backends{role="front",state="read"}': 1},
            {'backends{role="dns",state="read"}': 0, 'backends{role="dns",state="expected"}': 0},
            {'backends{role="front",state="read"}': 33, 'backends{role="front",state="expected"}': 33},
            {'backends{role="dns",state="read"}': 9, 'backends{role="dns",state="expected"}': 9},
            {'backends{role="dns",state="wire_verified"}': 2},
            {'classification{status="matched"}': 0, 'classification{status="matched_without_comparison"}': 1},
        ):
            with self.subTest(update=update), self.assertRaises(ProvisionError):
                compare.verify_snapshot(render({**self.metrics, **update}), self.now, owner="api")

    def test_refuses_duplicate_metrics_or_changed_custody(self):
        raw = render(self.metrics)
        with self.assertRaises(ProvisionError):
            compare.verify_snapshot(raw + "\n" + raw, self.now, owner="api")
        with self.assertRaises(ProvisionError):
            compare.verify_snapshot(raw, self.now, owner="observation-worker")

    def test_staged_comparison_is_distinct_from_enrollment_or_an_actual_collection(self):
        denied = {key: (0 if key.startswith("backends") else value) for key, value in self.metrics.items()
                  if not key.startswith(("status{", "classification{"))}
        denied.update({'status{status="input_unavailable"}': 1, 'classification{status="not_compared"}': 1,
                       "last_complete_timestamp_seconds": 0, "reference_timestamp_seconds": 0})
        for usable in (True, False):
            rows = {**denied, "credential_usable": int(usable)}
            self.assertEqual(compare.verify_denied_snapshot(render(rows), self.now, expect_usable=usable),
                             {"checkedAt": 991, "credentialUsable": usable})
            for update in ({"credential_checked_timestamp_seconds": 934},
                           {"credential_usable": int(not usable)}, {"last_complete_timestamp_seconds": 999},
                           {'backends{role="dns",state="read"}': 1}, {'status{status="enrollment_only"}': 1}):
                with self.subTest(update=update), self.assertRaises(ProvisionError):
                    compare.verify_denied_snapshot(render({**rows, **update}), self.now, expect_usable=usable)

    @patch.object(compare.gate, "verify_cluster")
    @patch.object(compare, "observe_access", return_value="api")
    @patch.object(compare, "verify_denied_snapshot", return_value={"credentialUsable": False})
    @patch.object(compare, "worker_snapshot", return_value=(("workload", 2, [("test-worker", "pod")]), {}))
    def test_staging_checks_database_and_inventory_denials_on_both_sides(self, snap, metrics, access, cluster):
        provision = Mock()
        provision.find_primary.return_value = ("primary", "uid")
        provision.kube.side_effect = ["initial", "final"]
        rollback, inventory = Mock(), Mock()
        args = provision, {}, {}, {"revision": "staged"}, "helper", rollback
        options = {"check_inventory_denied": inventory, "expect_usable": False, "clock": lambda: self.now}
        result = compare.observe_denied_current(*args, **options)
        self.assertEqual(result, {"credentialUsable": False, "owner": "api", "podUID": "pod", "generation": 2,
                                  "revision": "staged"})
        self.assertEqual(rollback.call_count, 2)
        self.assertEqual(inventory.call_count, 2)
        self.assertEqual(cluster.call_count, 2)
        self.assertEqual(snap.call_count, 3)
        self.assertEqual(metrics.call_args_list, [
            call("initial", self.now, expect_usable=False),
            call("final", self.now, expect_usable=False),
        ])
        self.assertEqual(access.call_args_list, [call(provision, ("primary", "uid"), enabled=False)] * 2)
        provision.kube.side_effect = None
        access.side_effect = ("api", ProvisionError("granted during observation"))
        with self.assertRaisesRegex(ProvisionError, "granted during observation"):
            compare.observe_denied_current(*args, **options)

    @patch.object(compare.gate, "verify_cluster")
    @patch.object(compare, "observe_access", return_value="api")
    @patch.object(compare, "worker_snapshot")
    def test_denial_receipt_uses_fresh_readback_and_refuses_a_restarted_pod(self, snap, _access, _cluster):
        provision = Mock()
        provision.find_primary.return_value = ("primary", "uid")
        old = (("workload", 2, [("test-worker", "pod")]), {"worker": ("process", 0, "start")})
        restart = (old[0], {"worker": ("replacement", 1, "later")})
        denied = {key: (0 if key.startswith("backends") else value) for key, value in self.metrics.items()
                  if not key.startswith(("status{", "classification{"))}
        denied.update({'status{status="input_unavailable"}': 1, 'classification{status="not_compared"}': 1,
                       "last_complete_timestamp_seconds": 0, "reference_timestamp_seconds": 0})
        args = provision, {}, {}, {"revision": "staged"}, "helper", Mock()
        for identity in (old, restart):
            snap.side_effect = [old, old, identity]
            provision.kube.side_effect = [render(denied), render({**denied, "credential_checked_timestamp_seconds": 1088})]
            now = iter((1000, 1090))
            options = {"check_inventory_denied": Mock(), "expect_usable": True, "clock": lambda: next(now)}
            if identity == old:
                self.assertEqual(compare.observe_denied_current(*args, **options)["checkedAt"], 1088)
            else:
                with self.assertRaisesRegex(ProvisionError, "changed at denied observation readback"):
                    compare.observe_denied_current(*args, **options)

    @patch.object(compare.enrolled, "verify_running_images")
    @patch.object(compare.enrolled, "verify_template")
    @patch.object(compare.enrolled, "verify_workload", return_value=("deploy-uid", 4, [("test-worker", "pod-uid")]))
    @patch.object(compare.gate, "verify_cluster")
    def test_capture_is_bound_to_current_exact_process_and_read_access(self, cluster, workload, template, images):
        provision = Mock()
        provision.config = {"role": "fugue_observation_fixture"}
        provision.find_primary.return_value = ("pg-primary", "primary-uid")
        provision.sql.return_value = "1\napi"
        provision.kube.return_value = render(self.metrics)
        rollback = Mock()
        worker = {"workloadUID": "deploy-uid", "accountUID": "account-uid"}
        candidate = {"revision": "d" * 40, "image": "immutable-test-image"}
        objects = {
            "deployment": {"metadata": {"uid": "deploy-uid", "generation": 4, "annotations": {
                "fugue.pro/production-config-sha": candidate["revision"]}}},
            "pod": {"metadata": {"uid": "pod-uid"}, "status": {"containerStatuses": [
                {"name": "observation-worker", "containerID": "test", "restartCount": 0, "state": {"running": {"startedAt": "x"}}}
            ]}},
            "serviceaccount": {"metadata": {"uid": "account-uid"}, "automountServiceAccountToken": False},
        }
        provision.get.side_effect = lambda kind, _: objects[kind]
        opts = (provision, {}, {"worker": worker}, candidate, "immutable-helper", rollback)
        fleet = {"front": ("front-a-uid", "front-b-uid"), "dns": ("dns-a-uid",)}
        serving = Mock(return_value=fleet)
        kwargs = {"backends": ("admitted-backend",), "approved_dns_nodes": ("dns-node",),
                  "observe_serving": serving, "clock": lambda: self.now}
        result = compare.observe_current(*opts, **kwargs)
        self.assertEqual(result["podUID"], "pod-uid")
        self.assertEqual(result["continuousCredentialRenewal"], "not_checked")
        metrics_read = call("get", "--raw",
                            "/api/v1/namespaces/fugue-system/pods/test-worker:9090/proxy/passive-asn-shadow/metrics")
        self.assertEqual(provision.kube.call_args_list, [metrics_read, metrics_read])
        self.assertEqual(rollback.call_count, 2)
        self.assertEqual(provision.sql.call_count, 2)
        self.assertIn("REPEATABLE READ READ ONLY", provision.sql.call_args.args[1])
        self.assertEqual(template.call_args.kwargs, {"inventory": True})
        self.assertEqual(images.call_count, 2)
        self.assertEqual(cluster.call_count, 2)
        self.assertEqual(workload.call_count, 2)
        self.assertEqual(serving.call_count, 2)
        serving.assert_called_with(provision, "pg-primary", 914, ("admitted-backend",), approved_dns_nodes=("dns-node",))

        provision.kube.side_effect = (render(self.metrics), render({**self.metrics, "reference_timestamp_seconds": 944}))
        with self.assertRaisesRegex(ProvisionError, "reference changed"):
            compare.observe_current(*opts, **kwargs)
        provision.kube.side_effect = None

        stale_after_checks = iter([self.now, self.now, self.now + 65])
        with self.assertRaisesRegex(ProvisionError, "missing or stale"):
            compare.observe_current(*opts, **{**kwargs, "clock": lambda: next(stale_after_checks)})

        serving.side_effect = (fleet, {**fleet, "dns": ("replacement-dns-uid",)})
        with self.assertRaisesRegex(ProvisionError, "changed while gathering"):
            compare.observe_current(*opts, **kwargs)
        serving.side_effect = None

        def restart_during_read(*_):
            objects["pod"]["status"]["containerStatuses"][0]["restartCount"] += 1
            return render(self.metrics)

        provision.kube.side_effect = restart_during_read
        with self.assertRaisesRegex(ProvisionError, "changed while gathering"):
            compare.observe_current(*opts, **kwargs)
        provision.sql.return_value = "1\nobservation-worker"
        with self.assertRaisesRegex(ProvisionError, "permissions or API custody"):
            compare.observe_current(*opts, **kwargs)
