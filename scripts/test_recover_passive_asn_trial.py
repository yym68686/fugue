from unittest import TestCase
from unittest.mock import Mock, patch

from scripts import recover_passive_asn_trial as recovery
from scripts.provision_observation_worker_database import ProvisionError


class RecoveryTest(TestCase):
    revision = "a" * 40
    run_id = "100001"
    repo = "example/repository"

    def test_verifies_exact_first_attempt_on_the_production_workflow(self):
        run = {"id": int(self.run_id), "run_attempt": 1, "head_sha": self.revision, "event": "push", "head_branch": "main",
               "path": ".github/workflows/ci.yml", "repository": {"full_name": self.repo},
               "head_repository": {"full_name": self.repo}}
        recovery.require_provenance(run, self.revision, self.run_id, self.repo)
        for field, value in (("id", 200002), ("run_attempt", 2), ("event", "pull_request"), ("head_branch", "canary"),
                             ("head_sha", "b" * 40), ("path", ".github/workflows/other.yml"), ("head_repository", None)):
            with self.subTest(field=field), self.assertRaisesRegex(ProvisionError, "original production workflow"):
                recovery.require_provenance({**run, field: value}, self.revision, self.run_id, self.repo)

    def test_reconstructs_historical_capabilities_without_candidate_or_artifact_checks(self):
        records = {"comparison.json": {"schema": recovery.select.COMPARISON_SCHEMA, "issuerRevision": "b" * 40,
                                       "issuerRun": "100002", "attempt": 1},
                   "database.json": {"exact": "database"}, "enrollment-observation.json": {"exact": "account"},
                   "comparison-stage.json": {"dnsNodes": ["test-dns"]}}

        def read(revision, path):
            self.assertEqual(revision, self.revision)
            return records[path.name]

        factory = Mock()
        with (patch.object(recovery.inventory, "InventoryRelease") as inventory,
              patch.object(recovery.journal, "TrialJournal") as journal,
              patch.object(recovery.comparison, "TrialCustody") as custody):
            for revoked in (True, False):
                custody.return_value.recover.return_value = revoked
                self.assertEqual(recovery.recover(self.revision, self.run_id, read_git=read, provision_factory=factory),
                                 {"trialRevision": self.revision, "runAttempt": self.run_id + "/1", "revoked": revoked})
        factory.assert_called_with(records["database.json"])
        inventory.assert_called_with(factory.return_value, records["enrollment-observation.json"], ["test-dns"], self.revision)
        journal.assert_called_with(inventory.return_value, self.run_id + "/1")
        custody.assert_called_with(factory.return_value, inventory.return_value, journal.return_value)

    def test_missing_or_malformed_historical_comparison_cannot_revoke(self):
        factory = Mock()
        with self.assertRaises(ProvisionError):
            recovery.recover(self.revision, self.run_id, read_git=lambda *_: {}, provision_factory=factory)
        factory.assert_not_called()
