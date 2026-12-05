"""Build the bound SQL for Passive ASN comparison and its exact compensation.

No entry point here can grant write authority or activate a comparison.
The release lane must first verify the running Worker and its rollback floor.
"""

from scripts.provision_observation_worker_database import ProvisionError, UID
from scripts.provision_quality_evidence_retention import worker_binding_sql
from scripts.verify_observation_writer_handoff import matches


SCHEMA = "fugue_passive_asn"
READ_FUNCTIONS = (
    "owner_v1()",
    "route_inventory_v1()",
    "client_mapping_v1()",
    "dns_candidates_v1(text)",
    "classification_witness_v1()",
    "classification_samples_v1(text[],text,timestamptz)",
)
TABLE_PRIVILEGES = "SELECT,INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER"
COLUMN_PRIVILEGES = "SELECT,INSERT,UPDATE,REFERENCES"
DIRECT_TABLES = ("public.fugue_edge_network_samples", "public.fugue_meta")


def direct_table_privilege_sql(role):
    """Detect direct privileges on the sample and checkpoint stores."""
    tables = ", ".join(f"('{name}')" for name in DIRECT_TABLES)
    return f"""EXISTS (
        SELECT FROM (VALUES {tables}) AS private(name)
        WHERE has_table_privilege('{role}', private.name, '{TABLE_PRIVILEGES}')
           OR has_any_column_privilege('{role}', private.name, '{COLUMN_PRIVILEGES}')
    )"""


def comparison_access_sql(provision, secret_uid, journal_uid, *, enabled):
    """Grant or revoke exactly the six read entry points; never change custody."""
    if type(enabled) is not bool or not matches(journal_uid, UID):
        raise ProvisionError("expected explicit Passive ASN comparison access mode and journal UID")
    role = provision.config["role"]
    functions = ", ".join(f"{SCHEMA}.{name}" for name in READ_FUNCTIONS)
    admitted = ", ".join(f"to_regprocedure('{SCHEMA}.{name}')" for name in READ_FUNCTIONS)
    if enabled:
        acl = f"GRANT USAGE ON SCHEMA {SCHEMA} TO {role};\nGRANT EXECUTE ON FUNCTION {functions} TO {role};"
        transition = "DO NOTHING"
        predicate = "AND NOT closed"
    else:
        acl = f"REVOKE EXECUTE ON FUNCTION {functions} FROM {role};\nREVOKE USAGE ON SCHEMA {SCHEMA} FROM {role};"
        transition = f"""DO UPDATE SET closed = true
        WHERE comparison_trial_acl.secret_uid = '{secret_uid}'::uuid
          AND comparison_trial_acl.reader_role = '{role}'"""
        predicate = "AND closed"
    expected = "true" if enabled else "false"
    return f"""BEGIN;
SET TRANSACTION ISOLATION LEVEL READ COMMITTED;
SET LOCAL search_path = pg_catalog;
SET LOCAL statement_timeout = '5s';
SET LOCAL lock_timeout = '250ms';
{worker_binding_sql(provision, secret_uid)}
DO $preflight$
DECLARE
    reader_functions regprocedure[] := ARRAY[{admitted}];
BEGIN
    -- Same writer exclusion as the activation path. It must not race this ACL.
    IF NOT pg_try_advisory_xact_lock(hashtextextended('edge-passive-asn-writer/v1',0)) THEN
        RAISE EXCEPTION 'Passive ASN writer lock is busy';
    END IF;
    IF fugue_passive_asn.owner_v1() <> 'api' THEN
        RAISE EXCEPTION 'Passive ASN comparison requires stable API custody';
    END IF;
    IF array_position(reader_functions, NULL) IS NOT NULL OR EXISTS (
        SELECT FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
        WHERE p.oid = ANY(reader_functions) AND
        (NOT p.prosecdef OR p.prokind <> 'f' OR p.proowner <> n.nspowner
         OR p.proconfig IS DISTINCT FROM ARRAY['search_path=pg_catalog'])
    ) THEN
        RAISE EXCEPTION 'Passive ASN reader capabilities are absent or not bound to the schema owner';
    END IF;
    IF has_schema_privilege('{role}', '{SCHEMA}', 'CREATE') OR EXISTS (
        SELECT FROM pg_class c
        WHERE c.relnamespace = to_regnamespace('{SCHEMA}') AND c.relkind IN ('r','p','v','m','f')
        AND (has_table_privilege('{role}', c.oid, '{TABLE_PRIVILEGES}')
             OR has_any_column_privilege('{role}', c.oid, '{COLUMN_PRIVILEGES}'))
    ) OR EXISTS (
        SELECT FROM pg_proc p WHERE p.pronamespace = to_regnamespace('{SCHEMA}')
        AND p.oid <> ALL(reader_functions) AND has_function_privilege('{role}', p.oid, 'EXECUTE')
    ) OR {direct_table_privilege_sql(role)} THEN
        RAISE EXCEPTION 'Passive ASN observation role already has excess authority';
    END IF;
    -- Grant and revoke use the same transaction lock. A winning revoke also
    -- records closure when the original request has not reached PostgreSQL.
    IF EXISTS (SELECT FROM {SCHEMA}.comparison_trial_acl
               WHERE reader_role = '{role}' AND NOT closed AND journal_uid <> '{journal_uid}'::uuid) THEN
        RAISE EXCEPTION 'another Passive ASN comparison owns the reader ACL';
    END IF;
    INSERT INTO {SCHEMA}.comparison_trial_acl (journal_uid,secret_uid,reader_role,closed)
    VALUES ('{journal_uid}'::uuid,'{secret_uid}'::uuid,'{role}',{'false' if enabled else 'true'})
    ON CONFLICT (journal_uid) {transition};
    IF NOT EXISTS (SELECT FROM {SCHEMA}.comparison_trial_acl
        WHERE journal_uid = '{journal_uid}'::uuid AND secret_uid = '{secret_uid}'::uuid
        AND reader_role = '{role}' {predicate}) THEN
        RAISE EXCEPTION 'Passive ASN comparison ACL journal is closed or does not match';
    END IF;
END
$preflight$;
{acl}
DO $postflight$
DECLARE
    reader_functions regprocedure[] := ARRAY[{admitted}];
BEGIN
    IF has_schema_privilege('{role}', '{SCHEMA}', 'USAGE') IS DISTINCT FROM {expected}
       OR EXISTS (SELECT FROM unnest(reader_functions) AS reader(oid)
                  WHERE has_function_privilege('{role}', reader.oid, 'EXECUTE') IS DISTINCT FROM {expected})
       OR {direct_table_privilege_sql(role)}
       OR fugue_passive_asn.owner_v1() <> 'api' THEN
        RAISE EXCEPTION 'Passive ASN comparison ACL or owner did not converge';
    END IF;
END
$postflight$;
COMMIT;
"""
