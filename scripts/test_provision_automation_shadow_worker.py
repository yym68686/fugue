import json
import os
from pathlib import Path
import subprocess
import unittest
from urllib.parse import urlsplit, urlunsplit

from scripts.provision_automation_shadow_worker import ROLE, SQL_SCHEMA, ShadowProvision
from scripts.provision_automation_shadow_analytics import AnalyticsProvision, USER_PREFIX
from scripts.provision_observation_worker_database import ProvisionError, scram_verifier


CONFIG = json.loads(Path("deploy/releases/automation-shadow-worker/database.json").read_text())
SECRET_UID = "f412acd8-1dfa-4a5d-a8ba-139a7e2e9452"
OTHER_UID = "8c260494-f882-4a14-8590-4bfb78bcfdc2"


class ShadowProvisionTest(unittest.TestCase):
    def test_rejects_wrong_identity_and_binding(self):
        with self.assertRaises(ProvisionError):
            ShadowProvision({**CONFIG, "role": "postgres"})
        with self.assertRaises(ProvisionError):
            ShadowProvision(CONFIG).role_sql(SECRET_UID, "not-a-verifier")

    def test_analytics_credential_is_bound_to_exact_endpoint_and_secret(self):
        provision = AnalyticsProvision(CONFIG)
        user = USER_PREFIX + "a" * 24
        password = "b" * 64
        body = provision.analytics_secret(user, password)
        body["metadata"]["uid"] = SECRET_UID
        self.assertEqual((user, password), provision.read_credential(body))
        for key, value in (("immutable", False), ("type", "kubernetes.io/basic-auth")):
            with self.assertRaises(ProvisionError):
                provision.read_credential({**body, key: value})
        unbound = AnalyticsProvision({**CONFIG, "clusterUID": OTHER_UID})
        with self.assertRaises(ProvisionError):
            unbound.read_credential(body)

    def test_real_postgres_installs_standby_functions_only(self):
        dsn = os.environ.get("FUGUE_AUTOMATION_PROVISION_TEST_DSN", "")
        if not dsn:
            self.skipTest("requires a disposable initialized PostgreSQL fixture")
        address = urlsplit(dsn)
        self.assertIn(address.scheme, ("postgres", "postgresql"))
        self.assertEqual(("127.0.0.1", "/fugue_test_automation_provision", "sslmode=disable", ""),
                         (address.hostname, address.path, address.query, address.fragment))

        def sql(body, uri=dsn, succeeds=True):
            result = subprocess.run(["psql", "-XAtqw", "-v", "ON_ERROR_STOP=1", uri],
                                    input=body, capture_output=True, text=True, timeout=15)
            if succeeds:
                self.assertEqual(result.returncode, 0, result.stderr)
            else:
                self.assertNotEqual(result.returncode, 0)
            return result.stdout.strip()

        self.assertEqual("t", sql(f"""
SELECT to_regnamespace('{SQL_SCHEMA}') IS NULL AND NOT EXISTS
    (SELECT FROM pg_roles WHERE rolname='{ROLE}')
"""))
        sql("REVOKE CREATE ON SCHEMA public FROM PUBLIC")
        identity = sql("SELECT system_identifier::text FROM pg_control_system()")
        provision = ShadowProvision({**CONFIG, "systemID": identity,
                                     "database": "fugue_test_automation_provision"})
        password = "b" * 64
        install = provision.role_sql(SECRET_UID, scram_verifier(password))
        sql(install)
        self.addCleanup(sql, f"DROP OWNED BY {ROLE}; DROP ROLE {ROLE};")
        sql(install)
        sql(provision.role_sql(OTHER_UID, scram_verifier("c" * 64)), succeeds=False)
        worker = urlunsplit(address._replace(netloc=f"{ROLE}:{password}@127.0.0.1:{address.port}"))
        self.assertEqual("api|0|0|f", sql(f"""
SELECT {SQL_SCHEMA}.read_owner_v1(),
    (SELECT count(*) FROM {SQL_SCHEMA}.list_policies_v1()),
    (SELECT completed FROM {SQL_SCHEMA}.read_progress_v1()),
    {SQL_SCHEMA}.record_pass_v1(true)
""", worker))
        sql("SELECT spec_json FROM public.fugue_apps", worker, succeeds=False)
        sql(f"SELECT {SQL_SCHEMA}.gate_policy_source_v1()", worker, succeeds=False)
        sql(f"GRANT SELECT (id) ON public.fugue_apps TO {ROLE}")
        sql(install, succeeds=False)


if __name__ == "__main__":
    unittest.main()
