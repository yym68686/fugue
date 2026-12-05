import unittest
from unittest.mock import Mock, patch
from uuid import UUID

from scripts import passive_asn_comparison_trial as trial
from scripts.provision_observation_worker_database import ProvisionError


def uid(value):
    return str(UUID(int=value))


class TrialTest(unittest.TestCase):
    def setUp(self):
        self.events = []
        self.secret_uid = uid(3)
        self.primary = ("postgres-1", uid(2))
        self.worker = ("worker-a", uid(1), "process1")
        self.sql_granted = False
        self.inventory_granted = False
        self.lose_sql_reply = False
        self.sql_revocation_fails = False
        self.inventory_grant_fails = False
        self.inventory_revocation_fails = False
        self.observation_fails = False
        self.now = 200
        self.observation_result = {"owner": "api", "classification": "matched", "dnsDecisionParity": "not_checked",
                                   "collectionStartedAt": 201}
        self.config = {"role": "fugue_observation_test", "secret": "test-login"}
        self.journal = Mock()
        self.record = ({"runAttempt": "1234567/1", "secretUID": self.secret_uid}, {"uid": uid(4), "resourceVersion": "9"})
        self.journal.arm.return_value = self.record
        self.trial = trial.ComparisonTrial(self, self, prove_standby=self.standby,
                                          worker_identity=lambda: self.worker, observe_match=self.observe, journal=self.journal,
                                          clock=lambda: self.now)
        mock = patch.object(trial.verify, "observe_access", side_effect=self.access)
        mock.start()
        self.addCleanup(mock.stop)

    def cluster(self):
        pass

    def find_primary(self):
        return self.primary

    def get(self, kind, name):
        assert (kind, name) == ("secret", "test-login")
        return self.secret_uid

    def credential(self, secret):
        return secret, "unused"

    def identity_sql(self):
        return "SELECT 1;"

    def sql(self, primary, body):
        assert primary == self.primary[0]
        self.assertIn(self.record[1]["uid"], body)
        if "\nGRANT USAGE " in body:
            self.events.append("grant SQL")
            self.assertTrue(self.inventory_granted)
            self.sql_granted = True
            if self.lose_sql_reply:
                raise ProvisionError("SQL connection lost")
        else:
            assert "\nREVOKE USAGE " in body
            self.events.append("revoke SQL")
            if self.sql_revocation_fails:
                raise ProvisionError("cannot reach bound primary")
            self.sql_granted = False

    def access(self, provision, primary, *, enabled=False):
        self.assertIs(provision, self)
        self.assertEqual(primary, self.primary)
        self.assertEqual(enabled, self.sql_granted)
        return "api"

    def verify(self, *, enabled):
        self.assertEqual(enabled, self.inventory_granted)

    def grant(self):
        self.events.append("grant RBAC")
        self.inventory_granted = True
        if self.inventory_grant_fails:
            raise ProvisionError("RBAC response lost")

    def compensate(self):
        self.events.append("revoke RBAC")
        if self.inventory_revocation_fails:
            raise ProvisionError("RBAC conflict")
        self.inventory_granted = False

    def standby(self):
        self.events.append("prove standby")
        self.assertFalse(self.sql_granted)
        self.assertFalse(self.inventory_granted)
        return self.worker

    def observe(self, started_after):
        self.events.append("compare")
        self.assertEqual(started_after, 200)
        self.now = 204
        self.assertTrue(self.sql_granted)
        self.assertTrue(self.inventory_granted)
        if self.observation_fails:
            raise ProvisionError("incomplete independent serving fleet")
        return self.observation_result

    def test_does_not_return_success_until_both_grants_are_revoked(self):
        result = self.trial.run()
        self.assertEqual(self.events, ["prove standby", "grant RBAC", "grant SQL", "compare", "revoke SQL", "revoke RBAC"])
        self.assertFalse(self.sql_granted)
        self.assertFalse(self.inventory_granted)
        self.assertIs(result["comparisonReadAccessRevoked"], True)
        self.assertIs(result["checkpointWrite"], False)
        self.journal.clear.assert_called_once_with(self.record)

    def test_preflight_drift_never_grants_or_revokes(self):
        self.trial.worker_identity = lambda: None
        with self.assertRaisesRegex(ProvisionError, "standby identity changed"):
            self.trial.run()
        self.assertEqual(self.events, ["prove standby"])
        self.journal.arm.assert_not_called()

    def test_lost_journal_create_reply_never_grants_access(self):
        self.journal.arm.side_effect = ProvisionError("journal create response lost")
        with self.assertRaisesRegex(ProvisionError, "journal create response lost"):
            self.trial.run()
        self.assertEqual(self.events, ["prove standby"])
        self.journal.clear.assert_not_called()

    def test_rbac_failure_does_not_touch_database(self):
        self.inventory_grant_fails = True
        with self.assertRaisesRegex(ProvisionError, "Kubernetes grant is unconfirmed; trial journal retained"):
            self.trial.run()
        self.assertEqual(self.events, ["prove standby", "grant RBAC", "revoke RBAC"])
        self.journal.clear.assert_not_called()
        self.journal.current.return_value = self.record
        self.inventory_granted = True  # A late binding create after cleanup.
        with self.assertRaisesRegex(ProvisionError, "not proven stopped"):
            self.trial.recover(lambda _: False)
        self.assertTrue(self.inventory_granted)
        self.assertTrue(self.trial.recover(lambda _: True))
        self.assertFalse(self.inventory_granted)
        self.journal.clear.assert_called_once_with(self.record)

    def test_lost_database_response_assumes_it_may_have_committed(self):
        self.lose_sql_reply = True
        with self.assertRaisesRegex(ProvisionError, "database grant is unconfirmed; trial journal retained"):
            self.trial.run()
        self.assertEqual(self.events, ["prove standby", "grant RBAC", "grant SQL", "revoke SQL", "revoke RBAC"])
        self.assertFalse(self.sql_granted or self.inventory_granted)
        self.journal.clear.assert_not_called()
        self.journal.current.return_value = self.record
        # Model a delayed completion occurring after the first revocation read.
        self.sql_granted = True
        with self.assertRaisesRegex(ProvisionError, "not proven stopped"):
            self.trial.recover(lambda _: False)
        self.assertTrue(self.sql_granted)
        self.assertTrue(self.trial.recover(lambda _: True))
        self.assertFalse(self.sql_granted)
        self.journal.clear.assert_called_once_with(self.record)

    def test_missing_observation_reverts_both_grants(self):
        self.observation_fails = True
        with self.assertRaisesRegex(ProvisionError, "incomplete independent"):
            self.trial.run()
        self.assertEqual(self.events[-2:], ["revoke SQL", "revoke RBAC"])
        self.assertFalse(self.sql_granted or self.inventory_granted)
        self.journal.clear.assert_called_once_with(self.record)

    def test_cleanup_failure_does_not_hide_independent_cleanup_or_certify_success(self):
        self.sql_revocation_fails = True
        with self.assertRaisesRegex(ProvisionError, "revocation is unproven for database reads"):
            self.trial.run()
        self.assertEqual(self.events[-2:], ["revoke SQL", "revoke RBAC"])
        self.assertFalse(self.inventory_granted)
        self.journal.clear.assert_not_called()
        self.primary = ("postgres-2", uid(4))
        self.sql_revocation_fails = False
        self.trial.compensate(self.secret_uid, self.record[1]["uid"])
        self.assertFalse(self.sql_granted)

    def test_recovery_does_not_revoke_a_replaced_database_login(self):
        self.inventory_granted = True
        with self.assertRaisesRegex(ProvisionError, "revocation is unproven for database reads"):
            self.trial.compensate(uid(4), self.record[1]["uid"])
        self.assertEqual(self.events, ["revoke RBAC"])
        self.assertFalse(self.inventory_granted)

    def test_recovery_requires_stopped_executor_and_releases_both_grants_first(self):
        self.inventory_granted = self.sql_granted = True
        self.journal.current.return_value = self.record
        with self.assertRaisesRegex(ProvisionError, "not proven stopped"):
            self.trial.recover(lambda _: False)
        self.assertEqual(self.events, [])
        self.journal.clear.assert_not_called()
        stopped = Mock(return_value=True)
        self.journal.clear.side_effect = lambda _: self.assertFalse(self.sql_granted or self.inventory_granted)
        self.assertTrue(self.trial.recover(stopped))
        stopped.assert_called_once_with("1234567/1")
        self.assertEqual(self.events, ["revoke SQL", "revoke RBAC"])
        self.journal.clear.assert_called_once_with(self.record)

    def test_recovery_without_a_journal_is_a_no_op(self):
        self.journal.current.return_value = None
        self.assertFalse(self.trial.recover(lambda _: self.fail("no attempt to confirm")))
        self.assertEqual(self.events, [])
        self.journal.clear.assert_not_called()

    def test_comparison_receipt_cannot_substitute_dns_or_worker_write_evidence(self):
        self.observation_result["owner"] = "worker"
        with self.assertRaisesRegex(ProvisionError, "did not prove classification"):
            self.trial.run()
        self.assertFalse(self.sql_granted or self.inventory_granted)

    def test_prior_or_future_comparison_metrics_do_not_satisfy_a_new_grant(self):
        for started_at in (None, 199, 200, 205, 201.0, True):
            self.now = 200
            self.observation_result["collectionStartedAt"] = started_at
            with self.subTest(started_at=started_at), self.assertRaisesRegex(ProvisionError, "did not prove classification"):
                self.trial.run()
            self.assertFalse(self.sql_granted or self.inventory_granted)
