"""Test that the preview login has exactly its two read capabilities."""

import os
import subprocess
import unittest
from urllib.parse import urlsplit, urlunsplit

from scripts.provision_guardian_route_recovery_preview import PreviewProvision, ROLE, SCHEMA, SECRET, SIGNATURES, ZERO_TEMP_SQL
from scripts.provision_observation_worker_database import ProvisionError, scram_verifier
from scripts.test_provision_observation_worker_database import CONFIG, SECRET_UID


def config(**values):
    return {**CONFIG, "schema": SCHEMA, "role": ROLE, "secret": SECRET, **values}


class PreviewProvisionTests(unittest.TestCase):
    def test_declaration_cannot_select_another_role_or_secret(self):
        for key in ("role", "secret", "schema"):
            with self.subTest(key=key), self.assertRaises(ProvisionError):
                PreviewProvision(config(**{key: "foreign"}))
        with self.assertRaises(ProvisionError):
            PreviewProvision(config(unreviewed="extra"))

    def test_invalid_credential_values_cannot_reach_sql(self):
        run = PreviewProvision(config())
        for uid, verifier in (("dummy", scram_verifier("a" * 64)), (SECRET_UID, "wrong")):
            with self.subTest(uid=uid), self.assertRaises(ProvisionError):
                run.role_sql(uid, verifier)

    def test_read_only_boundary_on_disposable_postgres(self):
        dsn = os.environ.get("FUGUE_GUARDIAN_PREVIEW_TEST_DSN", "")
        if not dsn:
            self.skipTest("requires a dedicated empty loopback PostgreSQL fixture")
        original = urlsplit(dsn)
        if original.hostname != "127.0.0.1" or original.path != "/fugue_guardian_preview_test":
            self.fail("refusing non-disposable preview test target")

        def sql(body, address=dsn):
            return subprocess.run(
                ["psql", "-qXAtw", "-v", "ON_ERROR_STOP=1", address],
                input=body, text=True, capture_output=True, check=False, timeout=15,
            )

        def ok(body, address=dsn):
            result = sql(body, address)
            self.assertEqual(result.returncode, 0, result.stderr)
            return result.stdout.strip()

        self.assertEqual(ok("SELECT to_regnamespace('fugue_platform_ownership') IS NULL;"), "t")
        identity = ok("SELECT system_identifier::text FROM pg_control_system();")
        run = PreviewProvision(config(database="fugue_guardian_preview_test", systemID=identity))
        verifier = scram_verifier("a" * 64)
        install = run.role_sql(SECRET_UID, verifier)
        self.assertNotEqual(sql(install).returncode, 0)
        ok(ZERO_TEMP_SQL.read_text())
        # Only the owner/marker, callable interface and safe function metadata
        # are required here. The real projection and checkpoint SQL are
        # exercised separately by the Go PostgreSQL schedule comparison.
        ok("""
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE TABLE public.fugue_meta (key text, value text);
CREATE SCHEMA fugue_platform_ownership;
CREATE TABLE fugue_platform_ownership.standby_installation (version integer);
INSERT INTO fugue_platform_ownership.standby_installation VALUES (1);
CREATE TABLE fugue_platform_ownership.writer (lane text);
CREATE TABLE fugue_platform_ownership.route_projection (body bytea);
CREATE FUNCTION fugue_platform_ownership.read_route_projection_v1() RETURNS text
  LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog AS $$SELECT 'projection'::text$$;
CREATE FUNCTION fugue_platform_ownership.preview_route_last_attempt_v1(text) RETURNS text
  LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog AS $$SELECT 'attempt'::text$$;
CREATE FUNCTION fugue_platform_ownership.read_route_node_v1(text) RETURNS text
  LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog AS $$SELECT NULL::text$$;
CREATE FUNCTION fugue_platform_ownership.put_route_checkpoint_v1() RETURNS void
  LANGUAGE sql VOLATILE SECURITY DEFINER SET search_path=pg_catalog
  AS $$INSERT INTO public.fugue_meta VALUES ('test', 'owned')$$;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA fugue_platform_ownership FROM PUBLIC;
""")
        self.assertEqual(ok(install), "1\n1")
        self.assertEqual(ok(run.role_sql(SECRET_UID, scram_verifier("b" * 64))), "1\n1")
        self.assertNotEqual(sql(run.role_sql("c" * 8 + "-cccc-cccc-cccc-" + "c" * 12, verifier)).returncode, 0)
        scoped = urlunsplit(original._replace(netloc=f"{ROLE}:{'a' * 64}@127.0.0.1:{original.port}"))
        self.assertEqual(ok("SHOW default_transaction_read_only;", scoped), "on")
        self.assertEqual(ok("SELECT fugue_platform_ownership.read_route_projection_v1(), "
                            "fugue_platform_ownership.preview_route_last_attempt_v1('test');", scoped),
                         "projection|attempt")
        for query in ("SELECT * FROM public.fugue_meta",
                      "SELECT * FROM fugue_platform_ownership.route_projection",
                      "SELECT fugue_platform_ownership.read_route_node_v1('test')",
                      "SELECT fugue_platform_ownership.put_route_checkpoint_v1()",
                      "INSERT INTO fugue_platform_ownership.route_projection DEFAULT VALUES",
                      "CREATE TABLE public.widened (id integer)"):
            with self.subTest(query=query):
                refusal = sql("SET default_transaction_read_only=off; " + query + ";", scoped)
                self.assertNotEqual(refusal.returncode, 0)
                self.assertIn("permission denied", refusal.stderr)

        # An unrelated inherited PUBLIC grant or a changed owner fails closed;
        # a re-run never silently widens or corrects existing custody.
        for extra, restore in (
            ("GRANT SELECT ON public.fugue_meta TO PUBLIC", "REVOKE SELECT ON public.fugue_meta FROM PUBLIC"),
            ("GRANT EXECUTE ON FUNCTION fugue_platform_ownership.read_route_node_v1(text) TO PUBLIC",
             "REVOKE EXECUTE ON FUNCTION fugue_platform_ownership.read_route_node_v1(text) FROM PUBLIC"),
            ("GRANT EXECUTE ON FUNCTION fugue_platform_ownership.read_route_projection_v1() TO PUBLIC",
             "REVOKE EXECUTE ON FUNCTION fugue_platform_ownership.read_route_projection_v1() FROM PUBLIC"),
            ("CREATE OR REPLACE FUNCTION fugue_input_safety.zero_temp_v1() RETURNS void "
             "LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $$BEGIN NULL; END$$",
             ZERO_TEMP_SQL.read_text()),
            ("INSERT INTO fugue_platform_ownership.writer VALUES ('offline-recovery')",
             "DELETE FROM fugue_platform_ownership.writer"),
        ):
            ok(extra)
            self.assertNotEqual(sql(install).returncode, 0)
            ok(restore)
        self.assertEqual(ok("SELECT count(*) FROM fugue_platform_ownership.writer;"), "0")
        self.assertEqual(ok("SELECT count(*) FROM fugue_platform_ownership.route_projection;"), "0")
        self.assertEqual(ok("SELECT count(*) FROM public.fugue_meta;"), "0")

    def test_capability_list_does_not_include_node_or_writer(self):
        self.assertEqual(SIGNATURES, ("read_route_projection_v1()", "preview_route_last_attempt_v1(text)"))


if __name__ == "__main__":
    unittest.main()
