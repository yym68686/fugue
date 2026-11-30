import os
import subprocess
import unittest
from urllib.parse import urlsplit

from scripts.apply_backup_execution_handoff import LEASE, OWNER, try_transfer


LEASE_UID = "00000000-1111-2222-3333-444444444444"


class Fixture:
    def __init__(self, command):
        self.command = command
        self.holder = None
        self.lease_checks = 0

    def identity_sql(self):
        return "SELECT 1 / CASE WHEN NOT pg_is_in_recovery() THEN 1 ELSE 0 END;"

    def sql(self, sql):
        return subprocess.check_output([*self.command, "-c", sql], text=True, timeout=12).strip()

    def get(self, kind, name):
        if (kind, name) != ("lease", LEASE):
            raise AssertionError("checked the wrong Lease")
        if self.sql(f"SELECT pg_try_advisory_xact_lock_shared(hashtextextended('{OWNER}',0));") != "f":
            raise AssertionError("legacy work could enter while the Lease was being read")
        self.lease_checks += 1
        return {"metadata": {"uid": LEASE_UID, "resourceVersion": "123"}, "spec": {"holderIdentity": self.holder}}


class BackupExecutionHandoff(unittest.TestCase):
    def test_postgres_owner_cannot_switch_until_running_work_and_lease_clear(self):
        dsn = os.environ.get("FUGUE_BACKUP_EXECUTION_HANDOFF_TEST_DSN")
        if not dsn:
            self.skipTest("requires a dedicated empty PostgreSQL handoff fixture")
        endpoint = urlsplit(dsn)
        self.assertIn(endpoint.hostname, ("127.0.0.1", "localhost"))
        self.assertEqual(endpoint.path, "/fugue_test_backup_execution_handoff")
        command = ["psql", dsn, "-XAtqw", "-v", "ON_ERROR_STOP=1"]
        fixture = Fixture(command)
        fixture.sql(f"""
CREATE TABLE public.fugue_meta(key text PRIMARY KEY,value text NOT NULL,updated_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE public.fugue_backup_runs(status text NOT NULL);
CREATE SCHEMA fugue_backup_execution;
CREATE FUNCTION fugue_backup_execution.owner_v1() RETURNS text LANGUAGE sql STABLE AS $$
  SELECT COALESCE((SELECT value FROM public.fugue_meta WHERE key='{OWNER}'),'api')
$$;
""")
        try:
            transfer = lambda: try_transfer(fixture, ("fixture",), LEASE_UID, command=lambda *_: command)
            owner = lambda: fixture.sql("SELECT fugue_backup_execution.owner_v1();")
            fixture.sql("INSERT INTO public.fugue_backup_runs(status) VALUES('running');")
            self.assertIsNone(transfer())
            self.assertEqual((owner(), fixture.lease_checks), ("api", 0))
            fixture.sql("UPDATE public.fugue_backup_runs SET status='succeeded';")
            fixture.holder = "backup/current"
            self.assertIsNone(transfer())
            self.assertEqual((owner(), fixture.lease_checks), ("api", 1))
            fixture.holder = None
            self.assertEqual(transfer(), "123")
            self.assertEqual((owner(), fixture.lease_checks), ("worker", 2))
            self.assertIsNone(transfer())
            self.assertEqual((owner(), fixture.lease_checks), ("worker", 2))
        finally:
            fixture.sql("DROP FUNCTION fugue_backup_execution.owner_v1(); DROP SCHEMA fugue_backup_execution; "
                        "DROP TABLE public.fugue_meta, public.fugue_backup_runs;")
