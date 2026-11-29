"""Backup inventory standby evidence rejects stale probes and unexpected credentials."""

from copy import deepcopy
import json
from pathlib import Path
import unittest

from scripts.provision_observation_worker_database import ProvisionError
from scripts.verify_backup_inventory_worker import standby_metrics, verify_template


class StandbyEvidenceTest(unittest.TestCase):
    def test_standby_requires_fresh_probes_for_every_backend_and_zero_commits(self):
        samples = {"store_available": 1, "owns_execution": 0, "last_commit_timestamp_seconds": 0,
                   "standby_backends": 2, "last_standby_timestamp_seconds": 100}

        def metrics(overrides):
            return "\n".join(f"fugue_backup_inventory_{name} {value}" for name, value in (samples | overrides).items())

        self.assertEqual(100, standby_metrics(metrics({}), 2, 101))
        for overrides in ({"store_available": 0}, {"owns_execution": 1}, {"last_commit_timestamp_seconds": 99},
                          {"standby_backends": 1}, {"last_standby_timestamp_seconds": 10}):
            with self.subTest(overrides=overrides), self.assertRaises(ProvisionError):
                standby_metrics(metrics(overrides), 2, 101)
        with self.assertRaises(ProvisionError):
            standby_metrics(metrics({}) + "\nfugue_backup_inventory_owns_execution 0", 2, 101)

    def test_worker_template_projects_only_the_database_and_backup_keys(self):
        path = Path(__file__).resolve().parents[1] / "deploy/releases/backup-inventory-worker/resources.json"
        template = json.loads(path.read_text())["items"][0]["spec"]["template"]
        verify_template(template, None)
        with_token = deepcopy(template)
        with_token["spec"]["automountServiceAccountToken"] = True
        with self.assertRaises(ProvisionError):
            verify_template(with_token, None)
        template["spec"]["containers"][0]["envFrom"] = [{"secretRef": {"name": "unrelated"}}]
        with self.assertRaises(ProvisionError):
            verify_template(template, None)


if __name__ == "__main__":
    unittest.main()
