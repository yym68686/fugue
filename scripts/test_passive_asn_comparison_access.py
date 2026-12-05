import os
import subprocess
import unittest
from urllib.parse import urlsplit

from scripts.passive_asn_comparison_access import READ_FUNCTIONS, comparison_access_sql
from scripts.provision_observation_worker_database import Provision, ProvisionError
from scripts.verify_passive_asn_comparison import observe_access, require_closed_trial_acl


UID = "aa4b1436-f1e6-49e3-9787-2ae344ae659a"
JOURNAL = "4251b360-f1e6-4abc-9000-4ae344ae6501"
LATER_JOURNAL = "4251b360-f1e6-4abc-9000-4ae344ae6502"
ROLE = "fugue_observation_passive_acl_fixture"
SCHEMA_OWNER = "fugue_passive_acl_schema_fixture"
CONFIG = {
    "schema": "fugue.observation-worker-database/v1",
    "namespace": "fixture",
    "cluster": "example",
    "clusterUID": UID,
    "systemID": "123456789012345678",
    "database": "fugue_passive_acl_test",
    "role": ROLE,
    "secret": "fixture-credential",
}


class ComparisonAccessTest(unittest.TestCase):
    def test_exact_allowlist_and_compensation(self):
        for enabled, verb, direction in ((True, "GRANT", "TO"), (False, "REVOKE", "FROM")):
            sql = comparison_access_sql(Provision(CONFIG), UID, JOURNAL, enabled=enabled)
            self.assertEqual([line for line in sql.splitlines() if line.startswith(("GRANT ", "REVOKE "))],
                             ([f"GRANT USAGE ON SCHEMA fugue_passive_asn TO {ROLE};"] if enabled else []) + [
                f"{verb} EXECUTE ON FUNCTION fugue_passive_asn.owner_v1(), fugue_passive_asn.route_inventory_v1(), "
                "fugue_passive_asn.client_mapping_v1(), fugue_passive_asn.dns_candidates_v1(text), "
                "fugue_passive_asn.classification_witness_v1(), "
                f"fugue_passive_asn.classification_samples_v1(text[],text,timestamptz) {direction} {ROLE};"
            ] + ([] if enabled else [f"REVOKE USAGE ON SCHEMA fugue_passive_asn FROM {ROLE};"]))
        for uid, journal, enabled in ((UID, JOURNAL, "true"), ("invalid", JOURNAL, True), (UID, "invalid", True)):
            with self.assertRaises(ProvisionError):
                comparison_access_sql(Provision(CONFIG), uid, journal, enabled=enabled)

    def test_real_acl_on_disposable_postgres(self):
        dsn = os.environ.get("FUGUE_PASSIVE_ACL_REHEARSAL_DSN", "")
        if not dsn:
            self.skipTest("disposable Passive ASN ACL PostgreSQL DSN not set")
        host = urlsplit(dsn)
        self.assertIn(host.hostname, ("127.0.0.1", "localhost"))
        self.assertEqual(host.path, "/" + CONFIG["database"])
        self.assertFalse(host.query and host.query != "sslmode=disable")

        def run(sql, *, ok=True):
            result = subprocess.run(["psql", "-XAtqw", "-v", "ON_ERROR_STOP=1", dsn],
                                    input=sql, capture_output=True, text=True, timeout=10)
            self.assertEqual(result.returncode == 0, ok, result.stderr)
            return result.stdout.strip() if ok else result.stderr

        # Use synthetic functions to test the ACL transitions independently
        # of the real read-port implementation tests in observationstorage.
        run(f"""
CREATE ROLE {ROLE} LOGIN NOINHERIT;
CREATE ROLE {SCHEMA_OWNER} NOLOGIN;
COMMENT ON ROLE {ROLE} IS 'fugue.observation-worker-database/v1:{UID}';
CREATE TABLE public.fugue_meta (owner text);
INSERT INTO public.fugue_meta VALUES ('api');
GRANT SELECT ON public.fugue_meta TO {SCHEMA_OWNER};
CREATE TABLE public.fugue_platform_quality_evidence (id text);
CREATE TABLE public.fugue_edge_network_samples (id text);
CREATE SCHEMA fugue_passive_asn;
CREATE TABLE fugue_passive_asn.inventory (id text);
CREATE TABLE fugue_passive_asn.comparison_trial_acl (
    journal_uid uuid PRIMARY KEY, secret_uid uuid NOT NULL, reader_role name NOT NULL, closed boolean NOT NULL
);
CREATE UNIQUE INDEX comparison_trial_acl_one_open ON fugue_passive_asn.comparison_trial_acl (reader_role) WHERE NOT closed;
CREATE FUNCTION fugue_passive_asn.owner_v1() RETURNS text LANGUAGE sql SECURITY DEFINER
  SET search_path = pg_catalog AS $$ SELECT owner FROM public.fugue_meta $$;
""" + "\n".join(
            f"CREATE FUNCTION fugue_passive_asn.{name} RETURNS text LANGUAGE sql SECURITY DEFINER "
            "SET search_path = pg_catalog AS $$ SELECT 'fixture'::text $$;"
            for name in (*READ_FUNCTIONS[1:], "save_checkpoint_v1(text)", "samples_v1()")
        ) + "\nREVOKE ALL ON ALL FUNCTIONS IN SCHEMA fugue_passive_asn FROM PUBLIC;\n" +
            f"ALTER SCHEMA fugue_passive_asn OWNER TO {SCHEMA_OWNER};\n"
            f"ALTER TABLE fugue_passive_asn.comparison_trial_acl OWNER TO {SCHEMA_OWNER};\n" + "\n".join(
                f"ALTER FUNCTION fugue_passive_asn.{name} OWNER TO {SCHEMA_OWNER};" for name in READ_FUNCTIONS
            ))
        config = {**CONFIG, "systemID": run("SELECT system_identifier FROM pg_control_system();")}
        class LocalProvision(Provision):
            def sql(self, primary, sql):
                return run(sql)

        provision = LocalProvision(config)
        primary = ("fixture-primary", UID)
        require_closed_trial_acl(provision, primary)
        grant = comparison_access_sql(provision, UID, JOURNAL, enabled=True)
        revoke = comparison_access_sql(provision, UID, JOURNAL, enabled=False)
        grant_later = comparison_access_sql(provision, UID, LATER_JOURNAL, enabled=True)
        revoke_later = comparison_access_sql(provision, UID, LATER_JOURNAL, enabled=False)
        run(f"GRANT SELECT(id) ON fugue_passive_asn.inventory TO {ROLE};")
        self.assertIn("excess authority", run(grant, ok=False))
        run(f"REVOKE SELECT(id) ON fugue_passive_asn.inventory FROM {ROLE};")
        run(f"GRANT SELECT(id) ON public.fugue_edge_network_samples TO {ROLE};")
        self.assertIn("excess authority", run(grant, ok=False))
        run(f"REVOKE SELECT(id) ON public.fugue_edge_network_samples FROM {ROLE};")
        run(f"GRANT UPDATE(owner) ON public.fugue_meta TO {ROLE};")
        self.assertIn("unsafe direct table privileges", run(grant, ok=False))
        self.assertEqual(run(f"SELECT has_schema_privilege('{ROLE}', 'fugue_passive_asn', 'USAGE');"), "f")
        run(f"REVOKE UPDATE(owner) ON public.fugue_meta FROM {ROLE};")
        run(f"GRANT EXECUTE ON FUNCTION fugue_passive_asn.samples_v1() TO {ROLE};")
        self.assertIn("excess authority", run(grant, ok=False))
        run(f"REVOKE EXECUTE ON FUNCTION fugue_passive_asn.samples_v1() FROM {ROLE};")
        run("ALTER FUNCTION fugue_passive_asn.route_inventory_v1() SET search_path = public;")
        self.assertIn("not bound to the schema owner", run(grant, ok=False))
        run("ALTER FUNCTION fugue_passive_asn.route_inventory_v1() SET search_path = pg_catalog;")
        run("UPDATE public.fugue_meta SET owner='observation-worker';")
        self.assertIn("stable API custody", run(grant, ok=False))
        run("UPDATE public.fugue_meta SET owner='api';")
        try:
            for sql in (grant, grant, revoke, revoke):
                run(sql)
                visible = run(f"SELECT has_schema_privilege('{ROLE}', 'fugue_passive_asn', 'USAGE');")
                self.assertEqual(visible, "t" if sql == grant else "f")
                if sql == grant:
                    self.assertEqual(observe_access(provision, primary), "api")
                    with self.assertRaises(ProvisionError):
                        observe_access(provision, primary, enabled=False)
                    with self.assertRaisesRegex(ProvisionError, "trial ACL requires recovery"):
                        require_closed_trial_acl(provision, primary)
                else:
                    with self.assertRaises(ProvisionError):
                        observe_access(provision, primary)
                    self.assertEqual(observe_access(provision, primary, enabled=False), "api")
                    require_closed_trial_acl(provision, primary)
            self.assertIn("ACL journal is closed", run(grant, ok=False))
            self.assertEqual(observe_access(provision, primary, enabled=False), "api")
            run(grant_later)
            self.assertIn("another Passive ASN comparison owns", run(revoke, ok=False))
            self.assertEqual(observe_access(provision, primary), "api")
            self.assertEqual(run(f"SET ROLE {ROLE}; SELECT fugue_passive_asn.owner_v1();"), "api")
            for statement in ("SELECT * FROM fugue_passive_asn.inventory",
                              "SELECT * FROM fugue_passive_asn.comparison_trial_acl",
                              "SELECT * FROM public.fugue_edge_network_samples",
                              "UPDATE public.fugue_meta SET owner='observation-worker'",
                              "SELECT fugue_passive_asn.save_checkpoint_v1('{}')",
                              "SELECT fugue_passive_asn.samples_v1()"):
                self.assertIn("permission denied", run(f"SET ROLE {ROLE}; {statement};", ok=False))
            run(f"GRANT UPDATE(id) ON public.fugue_edge_network_samples TO {ROLE};")
            with self.assertRaisesRegex(ProvisionError, "permissions or API custody"):
                observe_access(provision, primary)
            run(f"REVOKE UPDATE(id) ON public.fugue_edge_network_samples FROM {ROLE};")
            run(revoke_later)
            self.assertIn("permission denied", run(f"SET ROLE {ROLE}; SELECT fugue_passive_asn.owner_v1();", ok=False))
            self.assertEqual(run("SELECT fugue_passive_asn.owner_v1();"), "api")
            # A revocation can commit before the sent grant reaches PostgreSQL.
            early_close = "4251b360-f1e6-4abc-9000-4ae344ae6503"
            run(comparison_access_sql(provision, UID, early_close, enabled=False))
            self.assertIn("ACL journal is closed", run(comparison_access_sql(provision, UID, early_close, enabled=True), ok=False))
            self.assertEqual(observe_access(provision, primary, enabled=False), "api")
            run(f"GRANT USAGE ON SCHEMA fugue_passive_asn TO {ROLE};")
            with self.assertRaises(ProvisionError):
                observe_access(provision, primary, enabled=False)
            run(f"REVOKE USAGE ON SCHEMA fugue_passive_asn FROM {ROLE};")
        finally:
            run(f"""DROP SCHEMA fugue_passive_asn CASCADE;
DROP TABLE public.fugue_meta, public.fugue_platform_quality_evidence, public.fugue_edge_network_samples;
DROP ROLE {ROLE}, {SCHEMA_OWNER};""")


if __name__ == "__main__":
    unittest.main()
