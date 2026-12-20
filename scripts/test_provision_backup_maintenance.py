import hashlib
import os
import subprocess
import unittest
import tempfile
from pathlib import Path
from unittest.mock import patch
from urllib.parse import urlsplit

from scripts import apply_backup_maintenance_handoff as handoff
from scripts import provision_backup_execution as executor
from scripts.verify_backup_execution_rollout import observe_maintenance, retention_advanced, timestamp
from scripts.provision_backup_execution import (
    MAINTENANCE_INSTALLER, MAINTENANCE_MARKER_FUNCTION, ROLE, SCHEMA, SECRET,
    ExecutionProvision,
)
from scripts.provision_observation_worker_database import ProvisionError, scram_verifier


class LocalPrimary(ExecutionProvision):
    def __init__(self, command, system_id, database):
        super().__init__({"schema": SCHEMA, "role": ROLE, "secret": SECRET, "namespace": "test-system", "cluster": "test-db", "clusterUID": "00000000-1111-2222-3333-444444444444", "systemID": system_id, "database": database})
        self.command = command
        self.uid = "11111111-2222-3333-4444-555555555555"
        self.password = "a" * 64

    def get(self, kind, name):
        if (kind, name) != ("secret", SECRET):
            raise AssertionError("unexpected Kubernetes object")
        return self.secret_body(self.password) | {"metadata": {"uid": self.uid, "annotations": {self.binding_annotation: self.binding}}}

    def find_primary(self):
        return "test-db-1", "22222222-3333-4444-5555-666666666666"

    def sql(self, primary, body):
        if primary != self.find_primary()[0]:
            raise AssertionError("unexpected primary")
        result = subprocess.run(self.command, input=body, text=True, capture_output=True, timeout=15)
        if result.returncode:
            raise ProvisionError(result.stderr.strip())
        return result.stdout.strip()


class BackupMaintenanceProvision(unittest.TestCase):
    def setUp(self):
        dsn = os.environ.get("FUGUE_BACKUP_MAINTENANCE_TEST_DSN")
        if not dsn:
            self.skipTest("requires a dedicated initialized local PostgreSQL fixture")
        endpoint = urlsplit(dsn)
        self.assertIn(endpoint.hostname, ("127.0.0.1", "localhost"))
        self.assertEqual(endpoint.path, "/fugue_test_backup_maintenance")
        command = ["psql", dsn, "-XAtqw", "-v", "ON_ERROR_STOP=1"]
        system_id = subprocess.check_output([*command, "-c", "SELECT system_identifier FROM pg_control_system()"], text=True, timeout=10).strip()
        self.provision = LocalPrimary(command, system_id, endpoint.path[1:])

    def test_live_worker_upgrade_checks_all_three_predecessors_and_preserves_ownership(self):
        provision = self.provision
        sql = lambda body: provision.sql("test-db-1", body)
        sql("REVOKE CREATE ON SCHEMA public FROM PUBLIC;")
        previous = "ff527c48b1de416091b5496a82047a0e84a48da3"
        with tempfile.TemporaryDirectory() as directory:
            fixtures = {}
            for key, digest in zip(("INSTALLER", "CLEANUP_INSTALLER", "MAINTENANCE_INSTALLER"),
                                   executor.PRE_PROTECTION_DIGESTS, strict=True):
                name = getattr(executor, key).name
                path = Path(directory) / name
                path.write_bytes(subprocess.check_output(["git", "show", f"{previous}:internal/schemamigrate/{name}"]))
                self.assertEqual(hashlib.sha256(path.read_bytes()).hexdigest(), digest)
                fixtures[key] = path
            with patch.multiple(executor, **fixtures):
                sql(provision.role_sql(provision.uid, scram_verifier(provision.password)))
            self.addCleanup(sql, f"DELETE FROM public.fugue_meta WHERE key IN ('{handoff.EXECUTION_OWNER}','{handoff.OWNER}');"
                              f"DROP SCHEMA fugue_backup_execution CASCADE; DROP ROLE {ROLE};")
            with patch.multiple(executor, **fixtures):
                provision.install_cleanup()
                sql(f"INSERT INTO public.fugue_meta(key,value) VALUES ('{handoff.EXECUTION_OWNER}','worker');")
                self.assertEqual(provision.install_maintenance(), "api")
            with self.assertRaisesRegex(ProvisionError, "active worker owners"):
                provision.upgrade_protection()
            sql(f"INSERT INTO public.fugue_meta(key,value) VALUES ('{handoff.OWNER}','worker');")
            sql(f"COMMENT ON FUNCTION {MAINTENANCE_MARKER_FUNCTION} IS 'foreign';")
            with self.assertRaisesRegex(ProvisionError, "unknown backup capability"):
                provision.upgrade_protection()
            sql(f"COMMENT ON FUNCTION {MAINTENANCE_MARKER_FUNCTION} IS '{SCHEMA}:maintenance:{executor.PRE_PROTECTION_DIGESTS[2]}';")
            identity = f"SELECT oid FROM pg_roles WHERE rolname='{ROLE}';"
            before = sql(identity)
            self.assertEqual(provision.upgrade_protection(), "execution=worker maintenance=worker")
            self.assertEqual(provision.upgrade_protection(), "execution=worker maintenance=worker")
            self.assertEqual(sql(identity), before)
            self.assertEqual(sql("SELECT position('capacity_scope' in pg_get_functiondef("
                                 "'fugue_backup_execution.app_v1(text)'::regprocedure))>0;"), "t")
            self.assertEqual(sql(f"SELECT has_table_privilege('{ROLE}','public.fugue_backup_runs','SELECT');"), "f")

    def test_installation_is_additive_idempotent_and_refuses_drift(self):
        provision = self.provision
        sql = lambda body: provision.sql("test-db-1", body)
        sql("REVOKE CREATE ON SCHEMA public FROM PUBLIC;")
        sql(provision.role_sql(provision.uid, scram_verifier(provision.password)))
        scheduled_id = "storage_job_1780000000_abc123abc123"
        try:
            provision.install_cleanup()
            with self.assertRaisesRegex(ProvisionError, "requires active independent backup execution"):
                provision.install_maintenance()
            self.assertEqual(sql(f"SELECT to_regprocedure('{MAINTENANCE_MARKER_FUNCTION}') IS NULL;"), "t")
            sql("INSERT INTO public.fugue_meta(key,value) VALUES ('backup-execution/owner/v1','worker');")
            sql("INSERT INTO public.fugue_meta(key,value) VALUES ('backup-maintenance-writer/v1','worker');")
            with self.assertRaisesRegex(ProvisionError, "first maintenance capability installation requires API ownership"):
                provision.install_maintenance()
            sql("DELETE FROM public.fugue_meta WHERE key='backup-maintenance-writer/v1';")
            for _ in range(2):
                self.assertEqual(provision.install_maintenance(), "api")
                self.assertEqual(provision.maintenance_owner(provision.find_primary()), "api")
                self.assertEqual(sql("SELECT count(*) FROM public.fugue_meta WHERE key='backup-maintenance-writer/v1';"), "0")
            marker = f"{SCHEMA}:maintenance:{hashlib.sha256(MAINTENANCE_INSTALLER.read_bytes()).hexdigest()}"
            self.assertEqual(sql(f"SELECT obj_description('{MAINTENANCE_MARKER_FUNCTION}'::regprocedure,'pg_proc');"), marker)
            sql(f"COMMENT ON FUNCTION {MAINTENANCE_MARKER_FUNCTION} IS 'foreign';")
            with self.assertRaisesRegex(ProvisionError, "refusing to adopt a different backup maintenance capability"):
                provision.install_maintenance()
            with self.assertRaisesRegex(ProvisionError, "capability was not confirmed"):
                provision.maintenance_owner(provision.find_primary())
            self.assertEqual(sql(f"SELECT obj_description('{MAINTENANCE_MARKER_FUNCTION}'::regprocedure,'pg_proc');"), "foreign")

            sql(f"COMMENT ON FUNCTION {MAINTENANCE_MARKER_FUNCTION} IS '{marker}';")
            # Hold each conflicting gate in a separate PostgreSQL session.
            for lock in (handoff.LEGACY_LOCK, handoff.OWNER, handoff.EXECUTION_OWNER):
                with subprocess.Popen(provision.command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as locker:
                    locker.stdin.write(f"DO $$ BEGIN PERFORM pg_advisory_lock(hashtextextended('{lock}',0)); END $$;\n")
                    locker.stdin.write("SELECT 'locked';\n")
                    locker.stdin.flush()
                    self.assertEqual(locker.stdout.readline().strip(), "locked")
                    self.assertEqual(sql(handoff.transfer_sql(provision)), "1\nbusy")
                    self.assertEqual(provision.maintenance_owner(provision.find_primary()), "api")
                    locker.stdin.close()
                    self.assertEqual(locker.wait(timeout=5), 0)
            primary = provision.find_primary()
            self.assertEqual(sql(handoff.transfer_sql(provision)), "1\ncommitted")
            transferred = handoff.observe(provision, primary)
            self.assertEqual((transferred["owner"], transferred["status"], transferred["attempts"]), ("worker", "queued", 0))
            self.assertTrue(transferred["boundPreview"])
            self.assertEqual(sql(handoff.transfer_sql(provision)), "1\ncommitted")
            self.assertEqual(handoff.observe(provision, primary), transferred)
            job_id = transferred["jobId"]
            self.assertRegex(job_id, r"^storage_job_[0-9]{1,12}_[a-f0-9]{12}$")
            # Exercise the installed capability with only the Worker role.
            output = sql(f"""
BEGIN;
SET LOCAL ROLE {ROLE};
DO $$ BEGIN
    PERFORM pg_advisory_xact_lock(hashtextextended('{handoff.OWNER}',0));
    PERFORM pg_advisory_xact_lock_shared(hashtextextended('{handoff.EXECUTION_OWNER}',0));
END $$;
SELECT fugue_backup_execution.maintenance_save_v1('{job_id}',
    (fugue_backup_execution.maintenance_job_v1('{job_id}')->>'updated_at')::timestamptz,
    'running',1,clock_timestamp()+interval '5 minutes','',NULL);
SELECT fugue_backup_execution.maintenance_save_v1('{job_id}',
    (fugue_backup_execution.maintenance_job_v1('{job_id}')->>'updated_at')::timestamptz,
    'succeeded',1,NULL,'','{{"preview":true}}');
COMMIT;
""")
            self.assertEqual(output, "t\nt")
            completed = handoff.observe(provision, primary)
            self.assertEqual((completed["status"], completed["attempts"], completed["preview"]), ("succeeded", 1, True))
            self.assertEqual(sql(handoff.transfer_sql(provision)), "1\ncommitted")
            self.assertEqual(handoff.observe(provision, primary), completed)
            baseline = observe_maintenance(provision, primary)
            self.assertIsNone(baseline["lastRetention"])
            self.assertTrue(baseline["handoffPreviewCompleted"])
            output = sql(f"""
BEGIN;
SET LOCAL ROLE {ROLE};
DO $$ BEGIN
    PERFORM pg_advisory_xact_lock(hashtextextended('{handoff.OWNER}',0));
    PERFORM pg_advisory_xact_lock_shared(hashtextextended('{handoff.EXECUTION_OWNER}',0));
END $$;
SELECT fugue_backup_execution.maintenance_schedule_v1('{scheduled_id}','retention')->>'execute';
SELECT fugue_backup_execution.maintenance_save_v1('{scheduled_id}',
    (fugue_backup_execution.maintenance_job_v1('{scheduled_id}')->>'updated_at')::timestamptz,
    'running',1,clock_timestamp()+interval '5 minutes','',NULL);
SELECT fugue_backup_execution.maintenance_save_v1('{scheduled_id}',
    (fugue_backup_execution.maintenance_job_v1('{scheduled_id}')->>'updated_at')::timestamptz,
    'succeeded',1,NULL,'','{{"preview":false}}');
COMMIT;
""")
            self.assertEqual(output, "true\nt\nt")
            self.assertTrue(retention_advanced(observe_maintenance(provision, primary), timestamp(baseline["transferredAt"]), timestamp(baseline["observedAt"])))
        finally:
            sql(f"DELETE FROM public.fugue_storage_maintenance_jobs WHERE id='{scheduled_id}' " f"OR id=(SELECT value FROM public.fugue_meta WHERE key='{handoff.PROBE}');" f"DELETE FROM public.fugue_meta WHERE key IN ('{handoff.EXECUTION_OWNER}','{handoff.OWNER}','{handoff.PROBE}');" f"DROP SCHEMA fugue_backup_execution CASCADE; DROP ROLE {ROLE};")
