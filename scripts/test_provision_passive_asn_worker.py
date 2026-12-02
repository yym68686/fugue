import json
import os
from pathlib import Path
import subprocess
import unittest
from urllib.parse import urlsplit, urlunsplit

from scripts.provision_observation_worker_database import ProvisionError, scram_verifier
from scripts.provision_passive_asn_worker import CAPABILITIES, ROLE, SQL_SCHEMA, PassiveASNProvision


CONFIG = json.loads(Path("deploy/releases/observation-worker/passive-asn-database.json").read_text())
SECRET_UID = "f412acd8-1dfa-4a5d-a8ba-139a7e2e9452"
OTHER_UID = "8c260494-f882-4a14-8590-4bfb78bcfdc2"


class PassiveASNProvisionTests(unittest.TestCase):
    def test_exact_bound_login(self):
        for field, value in (("role", "fugue_observation_rollup"), ("secret", "wrong-secret")):
            with self.subTest(field=field), self.assertRaises(ProvisionError):
                PassiveASNProvision({**CONFIG, field: value})
        provision = PassiveASNProvision(CONFIG)
        with self.assertRaises(ProvisionError):
            provision.role_sql(SECRET_UID, "invalid")
        secret = provision.secret_body("a" * 64)
        secret["metadata"]["uid"] = SECRET_UID
        self.assertEqual((SECRET_UID, "a" * 64), provision.credential(secret))
        with self.assertRaises(ProvisionError):
            PassiveASNProvision({**CONFIG, "clusterUID": OTHER_UID}).credential(secret)

    def test_disposable_postgres_grants_are_exact_and_retry_preserves_owner(self):
        uri = os.environ.get("FUGUE_PASSIVE_ASN_PROVISION_TEST_DSN", "")
        if not uri:
            self.skipTest("requires a disposable initialized Passive ASN PostgreSQL fixture")
        address = urlsplit(uri)
        self.assertIn(address.scheme, ("postgres", "postgresql"))
        self.assertEqual(("127.0.0.1", "/fugue_test_passive_worker", "sslmode=disable", ""),
                         (address.hostname, address.path, address.query, address.fragment))

        def sql(body, dsn=uri, succeeds=True):
            result = subprocess.run(["psql", "-XAtqw", "-v", "ON_ERROR_STOP=1", dsn],
                                    input=body, capture_output=True, text=True, timeout=15)
            if succeeds:
                self.assertEqual(result.returncode, 0, result.stderr)
            else:
                self.assertNotEqual(result.returncode, 0)
            return result.stdout.strip()

        self.assertEqual("api", sql(f"SELECT {SQL_SCHEMA}.owner_v1()"))
        self.assertEqual("f", sql(f"SELECT EXISTS (SELECT FROM pg_roles WHERE rolname='{ROLE}')"))
        identity = sql("SELECT system_identifier::text FROM pg_control_system()")
        provision = PassiveASNProvision({**CONFIG, "systemID": identity,
                                         "database": "fugue_test_passive_worker"})
        password = "b" * 64
        install = provision.role_sql(SECRET_UID, scram_verifier(password))
        public_create = sql("SELECT EXISTS (SELECT FROM pg_namespace n, aclexplode(n.nspacl) a WHERE n.nspname='public' AND a.grantee=0 AND a.privilege_type='CREATE')")
        if public_create == "t":
            sql("REVOKE CREATE ON SCHEMA public FROM PUBLIC")
            self.addCleanup(sql, "GRANT CREATE ON SCHEMA public TO PUBLIC")
        sql(install)
        self.addCleanup(sql, f"DROP OWNED BY {ROLE}; DROP ROLE {ROLE};")
        sql(install)
        sql(provision.role_sql(OTHER_UID, scram_verifier("c" * 64)), succeeds=False)
        worker = urlunsplit(address._replace(netloc=f"{ROLE}:{password}@127.0.0.1:{address.port}"))
        self.assertEqual("api|f|f|f", sql(f"""
SELECT {SQL_SCHEMA}.owner_v1(),
    (SELECT admitted FROM {SQL_SCHEMA}.claim_checkpoint_v1()),
    {SQL_SCHEMA}.save_checkpoint_v1('{{}}'),
    {SQL_SCHEMA}.record_samples_v1('[]')
""", worker))
        granted = sql(f"SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE n.nspname='{SQL_SCHEMA}' AND has_function_privilege(p.oid,'EXECUTE')", worker)
        self.assertEqual(str(len(CAPABILITIES)), granted)
        for query in ("SELECT * FROM public.fugue_meta", "SELECT * FROM public.fugue_platform_artifacts",
                      f"SELECT * FROM {SQL_SCHEMA}.client_mapping", f"SELECT {SQL_SCHEMA}.admit_write_v1()"):
            sql(query, worker, succeeds=False)
        sql(f"GRANT EXECUTE ON FUNCTION {SQL_SCHEMA}.admit_write_v1() TO {ROLE}")
        sql(install, succeeds=False)
        sql(f"REVOKE EXECUTE ON FUNCTION {SQL_SCHEMA}.admit_write_v1() FROM {ROLE}")
        sql(f"REVOKE EXECUTE ON FUNCTION {SQL_SCHEMA}.progress_v1() FROM {ROLE}")
        sql(install, succeeds=False)
        self.assertEqual("api", sql(f"SELECT {SQL_SCHEMA}.owner_v1()"))


if __name__ == "__main__":
    unittest.main()
