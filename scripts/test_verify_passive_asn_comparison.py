from unittest import TestCase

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

    def test_refuses_an_incomplete_stale_or_empty_snapshot(self):
        for update in (
            {"reference_timestamp_seconds": 500},
            {"last_complete_timestamp_seconds": 990},
            {"last_complete_timestamp_seconds": 930},
            {"credential_usable": 0},
            {'backends{role="front",state="read"}': 1},
            {'backends{role="dns",state="read"}': 0, 'backends{role="dns",state="expected"}': 0},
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
