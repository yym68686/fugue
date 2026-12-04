from unittest import TestCase
from unittest.mock import Mock, call, patch

from scripts import verify_passive_asn_comparison as compare
from scripts.provision_observation_worker_database import ProvisionError


def render(rows):
    return "\n".join(f"fugue_passive_asn_shadow_{key} {value}.000000" for key, value in rows.items())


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
        self.assertEqual(result["dnsReads"], 1)
        self.assertEqual(result["continuousCredentialRenewal"], "not_checked")
        self.assertEqual(result["dnsDecisionParity"], "not_checked")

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
