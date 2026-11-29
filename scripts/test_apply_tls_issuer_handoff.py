import unittest
from unittest.mock import Mock, patch

from scripts import apply_tls_issuer_handoff as handoff
from scripts.provision_observation_worker_database import ProvisionError


class TLSIssuerHandoffTest(unittest.TestCase):
    def setUp(self):
        self.provision = Mock()
        self.primary = "primary", "primary-uid"
        self.provision.find_primary.return_value = self.primary
        self.provision.credential.return_value = ("a0000000-0000-0000-0000-000000000001", "unused")
        self.workload = "deployment-uid", 2, [("worker", "worker-uid")]
        self.api = {"revision": "api"}
        self.worker = {"revision": "worker"}
        self.rollback = {"revision": "rollback"}
        self.standby = {"owner": "api", "fenced": False, "policyGeneration": 12, "transferUnix": None}
        self.active = {**self.standby, "owner": "worker", "fenced": True, "transferUnix": 234}
        self.record = Mock()

    def test_reports_commit_before_confirming_active_pass(self):
        def observe(_, __, *, expected_owner, after=0):
            if expected_owner == "api":
                return {**self.standby, "pods": self.workload[2]}
            self.record.assert_called_once()
            self.assertEqual(after, self.active["transferUnix"])
            self.assertFalse(self.record.call_args.args[0]["activePassObserved"])
            return self.active

        with (patch.object(handoff, "verify_api", return_value=self.api),
              patch.object(handoff, "verify_worker_rollback"),
              patch.object(handoff, "verify_workload", return_value=self.workload),
              patch.object(handoff, "observe_owner", side_effect=[self.standby, self.active]),
              patch.object(handoff, "observe_release", side_effect=observe),
              patch.object(handoff, "activation_sql", return_value="activation")):
            result = handoff.transfer(self.provision, self.worker, self.rollback, "floor", record_boundary=self.record)
        self.provision.sql.assert_called_once_with(self.primary[0], "activation", busy_messages=())
        self.assertTrue(result["activePassObserved"])

    def test_rejects_source_or_rollback_before_attempting_transfer(self):
        with (patch.object(handoff, "verify_api", return_value=self.api),
              patch.object(handoff, "verify_worker_rollback", side_effect=ProvisionError("rollback unavailable"))):
            with self.assertRaisesRegex(ProvisionError, "rollback unavailable"):
                handoff.transfer(self.provision, self.worker, self.rollback, "floor", record_boundary=self.record)
        self.provision.sql.assert_not_called()
        self.record.assert_not_called()

    def test_retry_of_committed_transfer_does_not_repeat_mutation(self):
        with (patch.object(handoff, "verify_api", return_value=self.api),
              patch.object(handoff, "verify_worker_rollback"),
              patch.object(handoff, "observe_owner", return_value=self.active),
              patch.object(handoff, "observe_release", side_effect=ProvisionError("missing active pass"))):
            with self.assertRaisesRegex(ProvisionError, "missing active pass"):
                handoff.transfer(self.provision, self.worker, self.rollback, "floor", record_boundary=self.record)
        self.provision.sql.assert_not_called()
        self.assertEqual(self.record.call_args.args[0]["transferUnix"], 234)


if __name__ == "__main__":
    unittest.main()
