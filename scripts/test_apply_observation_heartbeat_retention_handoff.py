from unittest import TestCase
from unittest.mock import Mock, patch

from scripts.apply_observation_heartbeat_retention_handoff import SCHEMA, eligible, load_declaration, wait_progress
from scripts.provision_observation_worker_database import ProvisionError


def artifact(component, char):
    return {
        "image": f"registry.example/fugue/{component}@sha256:" + char * 64,
        "revision": char * 40,
    }


def progress(**values):
    return {"owner": "api", "completedAt": None, "completedPasses": 0, "integrityFailures": 0,
            "totalDeleted": 0, "fence": True, "transferAt": None, "hasChainCursor": False, **values}


class SignedHeartbeatHandoffTest(TestCase):
    def test_require_distinct_rollback_on_each_repository(self):
        request = {"schema": SCHEMA, "apiRollback": artifact("api", "a"), "workerRollback": artifact("worker", "b"),
                   "api": {**artifact("api", "c"), "deployment": "api", "container": "api", "replicas": 2},
                   "worker": {**artifact("worker", "d"), "deployment": "worker", "container": "worker", "replicas": 1}}
        self.assertEqual(load_declaration(request)["workerRollback"], request["workerRollback"])
        for rejected in (artifact("api", "b"), artifact("worker", "d")):
            with self.subTest(rejected=rejected), self.assertRaises(ProvisionError):
                load_declaration({**request, "workerRollback": rejected})

    def test_owns_only_standby_or_forward_with_database_fence(self):
        self.assertTrue(eligible(progress()))
        self.assertTrue(eligible(progress(owner="worker", transferAt="2026-12-02T01:00:00Z")))
        for inconsistent in (progress(fence=False), progress(completedPasses=1), progress(owner="worker"),
                             progress(transferAt="2026-12-02T01:00:00Z"), progress(owner="other")):
            with self.subTest(inconsistent=inconsistent):
                self.assertFalse(eligible(inconsistent))

    def test_requires_new_committed_chain_work_without_integrity_errors(self):
        primary = ("postgres-1", "fixture")
        db = Mock()
        db.find_primary.return_value = primary
        after = progress(owner="worker", transferAt="2026-12-02T01:00:00Z", completedAt="2026-12-02T01:00:05Z",
                         hasChainCursor=True, completedPasses=1)
        with patch("scripts.apply_observation_heartbeat_retention_handoff.read_progress", return_value=after):
            self.assertEqual(wait_progress(db, primary, progress(), 0), after)
            with self.assertRaises(ProvisionError):
                wait_progress(db, primary, progress(), 0, minimum_passes=2)
        for invalid in ({**after, "completedPasses": 0}, {**after, "hasChainCursor": False},
                        {**after, "integrityFailures": 1}, {**after, "owner": "api"}):
            with self.subTest(invalid=invalid), self.assertRaises(ProvisionError):
                with patch("scripts.apply_observation_heartbeat_retention_handoff.read_progress", return_value=invalid):
                    wait_progress(db, primary, progress(), 0)
