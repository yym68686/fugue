"""Test isolated preview and installation capabilities and release selection."""

import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
from urllib.parse import urlsplit, urlunsplit

from scripts.provision_guardian_route_recovery_preview import (
    AuthorizerProvision, AUTHORIZER_ROLE, AUTHORIZER_SCHEMA, AUTHORIZER_SECRET, AUTHORIZER_SIGNATURES, AUTHORIZER_SQL,
    InstallerProvision, INSTALLER_ROLE, INSTALLER_SCHEMA, INSTALLER_SECRET, INSTALLER_SIGNATURES, INSTALLER_SQL,
    PreviewProvision, ROLE, SCHEMA, SECRET, SIGNATURES, ZERO_TEMP_SQL,
)
from scripts.observe_api_route_recovery_baseline import SCHEMA as BASELINE_SCHEMA
from scripts.provision_observation_worker_database import ProvisionError, scram_verifier
from scripts.test_provision_observation_worker_database import CONFIG, SECRET_UID


def config(**values):
    return {**CONFIG, "schema": SCHEMA, "role": ROLE, "secret": SECRET, **values}


def installer_config(**values):
    return {**CONFIG, "schema": INSTALLER_SCHEMA, "role": INSTALLER_ROLE, "secret": INSTALLER_SECRET, **values}


def authorizer_config(**values):
    return {**CONFIG, "schema": AUTHORIZER_SCHEMA, "role": AUTHORIZER_ROLE, "secret": AUTHORIZER_SECRET, **values}


class PreviewProvisionTests(unittest.TestCase):
    def test_declaration_cannot_select_another_role_or_secret(self):
        for key in ("role", "secret", "schema"):
            with self.subTest(key=key), self.assertRaises(ProvisionError):
                PreviewProvision(config(**{key: "foreign"}))
        with self.assertRaises(ProvisionError):
            PreviewProvision(config(unreviewed="extra"))
        with self.assertRaises(ProvisionError):
            PreviewProvision(installer_config())
        with self.assertRaises(ProvisionError):
            InstallerProvision(config())
        with self.assertRaises(ProvisionError):
            InstallerProvision(installer_config(role=ROLE))
        with self.assertRaises(ProvisionError):
            AuthorizerProvision(installer_config())
        with self.assertRaises(ProvisionError):
            AuthorizerProvision(authorizer_config(role=INSTALLER_ROLE))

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
        # The real projection and checkpoint SQL are exercised by the Go
        # PostgreSQL schedule comparison. This fixture tests database ACLs.
        ok("""
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE TABLE public.fugue_meta (key text, value text);
CREATE SCHEMA fugue_platform_ownership;
CREATE TABLE fugue_platform_ownership.standby_installation (version integer);
INSERT INTO fugue_platform_ownership.standby_installation VALUES (1);
CREATE TABLE fugue_platform_ownership.writer (lane text);
CREATE TABLE fugue_platform_ownership.route_projection (body bytea);
CREATE TABLE fugue_platform_ownership.route_projection_install_intent (
  singleton boolean, body_sha bytea, signature_sha bytea, source_sha bytea, expires_at timestamptz
);
CREATE FUNCTION fugue_platform_ownership.read_route_projection_v1() RETURNS text
  LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog AS $$SELECT 'projection'::text$$;
CREATE FUNCTION fugue_platform_ownership.preview_route_last_attempt_v1(text) RETURNS text
  LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog AS $$SELECT 'attempt'::text$$;
CREATE FUNCTION fugue_platform_ownership.read_route_node_v1(text) RETURNS text
  LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog AS $$SELECT NULL::text$$;
CREATE FUNCTION fugue_platform_ownership.put_route_checkpoint_v1() RETURNS void
  LANGUAGE sql VOLATILE SECURITY DEFINER SET search_path=pg_catalog
  AS $$INSERT INTO public.fugue_meta VALUES ('test', 'owned')$$;
""")
        install_sql = INSTALLER_SQL.read_text().split(
            "CREATE FUNCTION fugue_platform_ownership.install_route_projection_v1(", 1,
        )[1]
        ok("CREATE FUNCTION fugue_platform_ownership.install_route_projection_v1(" + install_sql
           + "\nREVOKE ALL ON ALL FUNCTIONS IN SCHEMA fugue_platform_ownership FROM PUBLIC;")
        self.assertEqual(ok(install), "1\n1")
        self.assertEqual(ok(run.role_sql(SECRET_UID, scram_verifier("b" * 64))), "1\n1")
        self.assertNotEqual(sql(run.role_sql("c" * 8 + "-cccc-cccc-cccc-" + "c" * 12, verifier)).returncode, 0)
        installer = InstallerProvision(installer_config(database="fugue_guardian_preview_test", systemID=identity))
        install_only = installer.role_sql(SECRET_UID, verifier)
        self.assertEqual(ok(install_only), "1\n1")
        self.assertEqual(ok(install_only), "1\n1")
        self.assertEqual(ok(install), "1\n1")
        ok("""
CREATE TABLE public.fugue_platform_artifact_contents (content_hash text, content_kind text, content_json jsonb);
CREATE TABLE public.fugue_platform_artifacts (
    id text, artifact_kind text, scope_json jsonb, scope_key text, schema_version text, generation text,
    generation_sequence bigint, status text, content_hash text, content_json jsonb, content_ref_hash text,
    compatibility_floor text, metadata_json jsonb, created_by_type text, created_by_id text, provenance_json jsonb
);
CREATE FUNCTION fugue_platform_ownership.route_projection_install_source_v1(
    wanted_release text,wanted_version bigint,wanted_fence bigint)
    RETURNS TABLE(policy_id text,dns_id text,static_id text,source_sha bytea)
    LANGUAGE sql VOLATILE SET search_path=pg_catalog AS
    $$SELECT NULL::text,NULL::text,NULL::text,NULL::bytea WHERE false$$;
REVOKE ALL ON FUNCTION fugue_platform_ownership.route_projection_install_source_v1(text,bigint,bigint) FROM PUBLIC;
""")
        ok(AUTHORIZER_SQL.read_text())
        authorizer = AuthorizerProvision(authorizer_config(database="fugue_guardian_preview_test", systemID=identity))
        authorization_only = authorizer.role_sql(SECRET_UID, verifier)
        self.assertEqual(ok(authorization_only), "1\n1")
        self.assertEqual(ok(authorization_only), "1\n1")
        authorizer_dsn = urlunsplit(original._replace(netloc=f"{AUTHORIZER_ROLE}:{'a' * 64}@127.0.0.1:{original.port}"))
        self.assertEqual(ok("SHOW default_transaction_read_only;", authorizer_dsn), "on")
        self.assertEqual(ok(
            "BEGIN ISOLATION LEVEL REPEATABLE READ READ WRITE;"
            "SELECT fugue_platform_ownership.authorize_route_projection_v1('absent',1,1,"
            "decode(repeat('aa',32),'hex'),decode(repeat('bb',32),'hex'),decode(repeat('cc',32),'hex')); COMMIT;",
            authorizer_dsn,
        ), "f")
        for query in ("SELECT * FROM public.fugue_platform_artifacts",
                      "SELECT * FROM fugue_platform_ownership.route_projection_install_intent",
                      "SELECT * FROM fugue_platform_ownership.route_projection_install_source_v1('absent',1,1)",
                      "SELECT fugue_platform_ownership.install_route_projection_v1(NULL,NULL)",
                      "SELECT fugue_platform_ownership.preview_route_last_attempt_v1('test')",
                      "SELECT fugue_platform_ownership.put_route_checkpoint_v1()"):
            with self.subTest(authorizer_query=query):
                refusal = sql("SET default_transaction_read_only=off; " + query + ";", authorizer_dsn)
                self.assertNotEqual(refusal.returncode, 0)
                self.assertIn("permission denied", refusal.stderr)
        installer_dsn = urlunsplit(original._replace(netloc=f"{INSTALLER_ROLE}:{'a' * 64}@127.0.0.1:{original.port}"))
        self.assertEqual(ok("SHOW default_transaction_read_only;", installer_dsn), "on")
        self.assertEqual(ok(
            "BEGIN ISOLATION LEVEL REPEATABLE READ READ WRITE;"
            "SELECT fugue_platform_ownership.install_route_projection_v1("
            "decode('7b7d','hex'),decode(repeat('11',64),'hex')); COMMIT;", installer_dsn,
        ), "f")
        ok("CREATE OR REPLACE FUNCTION fugue_platform_ownership.install_route_projection_v1("
           "projection_body bytea, projection_signature bytea) RETURNS boolean LANGUAGE plpgsql "
           "VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $$BEGIN RETURN false; END$$;")
        self.assertNotEqual(sql(install_only).returncode, 0)
        ok("CREATE OR REPLACE FUNCTION fugue_platform_ownership.install_route_projection_v1(" + install_sql)
        for query in ("SELECT * FROM public.fugue_meta",
                      "SELECT * FROM fugue_platform_ownership.route_projection_install_intent",
                      "SELECT fugue_platform_ownership.read_route_projection_v1()",
                      "SELECT fugue_platform_ownership.preview_route_last_attempt_v1('test')",
                      "SELECT fugue_platform_ownership.put_route_checkpoint_v1()"):
            with self.subTest(installer_query=query):
                refusal = sql("SET default_transaction_read_only=off; " + query + ";", installer_dsn)
                self.assertNotEqual(refusal.returncode, 0)
                self.assertIn("permission denied", refusal.stderr)
        scoped = urlunsplit(original._replace(netloc=f"{ROLE}:{'a' * 64}@127.0.0.1:{original.port}"))
        self.assertEqual(ok("SHOW default_transaction_read_only;", scoped), "on")
        self.assertEqual(ok("SELECT fugue_platform_ownership.read_route_projection_v1(), "
                            "fugue_platform_ownership.preview_route_last_attempt_v1('test');", scoped),
                         "projection|attempt")
        for query in ("SELECT * FROM public.fugue_meta",
                      "SELECT * FROM fugue_platform_ownership.route_projection",
                      "SELECT fugue_platform_ownership.read_route_node_v1('test')",
                      "SELECT fugue_platform_ownership.put_route_checkpoint_v1()",
                      "SELECT fugue_platform_ownership.install_route_projection_v1(NULL,NULL)",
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
            self.assertNotEqual(sql(install_only).returncode, 0)
            self.assertNotEqual(sql(authorization_only).returncode, 0)
            ok(restore)
        self.assertEqual(ok("SELECT count(*) FROM fugue_platform_ownership.writer;"), "0")
        self.assertEqual(ok("SELECT count(*) FROM fugue_platform_ownership.route_projection;"), "0")
        self.assertEqual(ok("SELECT count(*) FROM public.fugue_meta;"), "0")

    def test_capability_list_does_not_include_node_or_writer(self):
        self.assertEqual(SIGNATURES, ("read_route_projection_v1()", "preview_route_last_attempt_v1(text)"))
        self.assertEqual(INSTALLER_SIGNATURES, ("install_route_projection_v1(bytea,bytea)",))
        self.assertEqual(AUTHORIZER_SIGNATURES, (
            "read_route_projection_authorization_v1(text,bigint,bigint)",
            "authorize_route_projection_v1(text,bigint,bigint,bytea,bytea,bytea)",
        ))


@unittest.skipUnless(shutil.which("git") and shutil.which("jq"), "Git and jq required for release selection")
class ReleaseSelectionTests(unittest.TestCase):
    def test_only_one_pinned_declaration_without_component_releases(self):
        source = Path(__file__).resolve().parents[1]
        with tempfile.TemporaryDirectory() as directory:
            repo = Path(directory)

            def git(*args):
                return subprocess.check_output(["git", *args], cwd=repo, stderr=subprocess.PIPE, text=True).strip()

            git("init")
            git("config", "user.name", "Release fixture")
            git("config", "user.email", "fixture@example.test")
            git("config", "commit.gpgsign", "false")
            git("config", "core.hooksPath", str(repo / "no-hooks"))
            git("commit", "--allow-empty", "-m", "base")
            base = git("rev-parse", "HEAD")
            declarations = repo / "deploy/releases/guardian"
            declarations.mkdir(parents=True)
            plan = repo / "plan.json"
            output = repo / "github-output"

            def select(releases=(), pinned=None, accepted=True):
                plan.write_text(json.dumps({"releases": releases}))
                output.write_text("")
                env = {**os.environ, "BASE_SHA": base, "GITHUB_SHA": pinned or git("rev-parse", "HEAD"),
                       "GITHUB_OUTPUT": str(output), "PLAN": str(plan), "PYTHONPATH": str(source)}
                result = subprocess.run(
                    ["bash", str(source / "scripts/guardian_route_preview_database_release.sh"), "select"],
                    cwd=repo, env=env, text=True, capture_output=True, timeout=10,
                )
                if accepted:
                    self.assertEqual(result.returncode, 0, result.stderr)
                return result.returncode, output.read_text().strip()

            self.assertEqual(select(), (0, ""))
            (declarations / "route-projection-installer-database.json").write_text(json.dumps(installer_config()))
            git("add", "deploy")
            git("commit", "-m", "installer")
            self.assertEqual(select(), (0, "selected=true"))
            self.assertNotEqual(select([{"component": "guardian"}], accepted=False)[0], 0)
            self.assertNotEqual(select(pinned=base, accepted=False)[0], 0)
            (repo / "unrelated.txt").write_text("unrelated\n")
            git("add", "unrelated.txt")
            git("commit", "--amend", "--no-edit")
            self.assertNotEqual(select(accepted=False)[0], 0)
            git("rm", "unrelated.txt")
            (declarations / "route-preview-database.json").write_text(json.dumps(config()))
            git("add", "deploy")
            git("commit", "--amend", "--no-edit")
            self.assertNotEqual(select(accepted=False)[0], 0)
            git("rm", "deploy/releases/guardian/route-projection-installer-database.json")
            git("commit", "--amend", "--no-edit")
            self.assertEqual(select(), (0, "selected=true"))
            git("rm", "deploy/releases/guardian/route-preview-database.json")
            declarations.mkdir(parents=True, exist_ok=True)
            (declarations / "route-projection-authorizer-database.json").write_text(json.dumps(authorizer_config()))
            git("add", "deploy")
            git("commit", "--amend", "--no-edit")
            self.assertEqual(select(), (0, "selected=true"))
            baseline = declarations / "api-route-recovery-baseline.json"
            baseline.write_text(json.dumps({"schema": BASELINE_SCHEMA, "revision": "a" * 40,
                                            "image": "ghcr.io/yym68686/fugue-api@sha256:" + "b" * 64,
                                            "request": 1}))
            git("add", "deploy")
            git("commit", "--amend", "--no-edit")
            self.assertNotEqual(select(accepted=False)[0], 0)
            git("rm", "deploy/releases/guardian/route-projection-authorizer-database.json")
            git("commit", "--amend", "--no-edit")
            self.assertEqual(select(), (0, "selected=true"))


if __name__ == "__main__":
    unittest.main()
