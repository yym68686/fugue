import json
import unittest
from unittest.mock import Mock, patch

from scripts.observe_database_import_handoff import observe_database, observe_handoff
from scripts.provision_observation_worker_database import ProvisionError


PRIMARY = ("postgres-1", "primary-uid")
WORKER = {"revision": "a" * 40}
ROLLBACK = ("b" * 40, "ghcr.io/example/worker@sha256:" + "c" * 64)
FLOOR = "d" * 40


class ObserveDatabaseImportHandoffTest(unittest.TestCase):
    def test_database_read_is_read_only_and_still_api_owned(self):
        provision = Mock()
        provision.identity_sql.return_value = "SELECT 1;"
        report = {"owner": "api", "hasLegacyFence": False, "hasRunningImport": True}
        provision.sql.return_value = "1\n" + json.dumps(report)
        self.assertEqual(observe_database(provision, PRIMARY), report)
        pod, query = provision.sql.call_args.args
        self.assertEqual(pod, PRIMARY[0])
        self.assertTrue(query.strip().startswith("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;"))
        for change in ({"owner": "worker"}, {"hasLegacyFence": True}):
            with self.subTest(change=change), self.assertRaises(ProvisionError):
                provision.sql.return_value = "1\n" + json.dumps({**report, **change})
                observe_database(provision, PRIMARY)

    @patch("scripts.observe_database_import_handoff.observe_database", return_value={"owner": "api"})
    @patch("scripts.observe_database_import_handoff.observe_registry_gc", return_value={"present": False})
    @patch("scripts.observe_database_import_handoff.observe_runtimes")
    @patch("scripts.observe_database_import_handoff.checked_rollback", return_value=ROLLBACK)
    @patch("scripts.observe_database_import_handoff.verify_standby", return_value={"primary": PRIMARY})
    def test_evidence_distinguishes_incompatible_rollback_from_changed_runtime(
        self, _verify_standby, _checked_rollback, runtimes, _registry, _database
    ):
        provision = Mock()
        provision.find_primary.return_value = PRIMARY
        observed = {"api": {"rollback": {"schemaReplayCompatible": False}}}
        runtimes.return_value = observed
        report = observe_handoff(provision, WORKER, FLOOR)
        self.assertEqual(report["runtimes"], observed)
        self.assertFalse(report["writerTransferred"])
        runtimes.side_effect = [observed, {"api": {"rollback": {"schemaReplayCompatible": True}}}]
        with self.assertRaisesRegex(ProvisionError, "changed during observation"):
            observe_handoff(provision, WORKER, FLOOR)


if __name__ == "__main__":
    unittest.main()
