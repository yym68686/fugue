-- Install using the administrator that owns TLS issuance metadata.
-- Grant SELECT on this projection separately to the independent reader.
BEGIN;
SET LOCAL search_path = pg_catalog;
SET LOCAL statement_timeout = '5s';
SET LOCAL lock_timeout = '250ms';

DO $ownership$
BEGIN
    IF NOT EXISTS (
        SELECT FROM pg_namespace n
        JOIN pg_class m ON m.oid = 'public.fugue_meta'::regclass AND m.relowner = n.nspowner
        JOIN pg_roles r ON r.oid = n.nspowner AND r.rolsuper
        WHERE n.nspname = 'fugue_tls_issuer' AND r.rolname = current_user
    ) THEN
        RAISE EXCEPTION 'TLS issuer observation requires the metadata and schema administrator';
    END IF;
END
$ownership$;

CREATE OR REPLACE VIEW fugue_tls_issuer.writer_observation_v1
WITH (security_barrier = true) AS
WITH ownership AS (
    SELECT COALESCE(w.value, 'api') AS writer, w.updated_at
    FROM (SELECT 1) seed
    LEFT JOIN public.fugue_meta w ON w.key = 'tls-issuance/v1/writer'
)
SELECT o.writer,
       (p.value::jsonb->>'generation')::bigint AS policy_generation,
       EXTRACT(EPOCH FROM o.updated_at)::bigint AS transfer_unix,
       NOT pg_has_role(d.datdba, m.relowner, 'MEMBER')
           AND NOT has_table_privilege(d.datdba, m.oid, 'TRUNCATE,TRIGGER')
           AND EXISTS (
               SELECT FROM pg_trigger t JOIN pg_proc f ON f.oid = t.tgfoid
               WHERE t.tgrelid = m.oid AND t.tgname = 'fugue_tls_issuer_writer_v1'
                   AND t.tgenabled = 'A' AND t.tgtype = 31 AND t.tgqual IS NULL
                   AND NOT t.tgisinternal AND t.tgnargs = 0
                   AND f.proowner = m.relowner AND NOT f.prosecdef
                   AND f.oid = to_regprocedure('fugue_tls_issuer.guard_legacy_state_v1()')
           ) AS fenced,
       o.writer = 'api'
           AND NOT pg_has_role(d.datdba, m.relowner, 'MEMBER')
           AND NOT has_table_privilege(d.datdba, m.oid, 'TRUNCATE,TRIGGER')
           AND NOT EXISTS (
               SELECT FROM pg_trigger t
               WHERE t.tgrelid = m.oid AND t.tgname = 'fugue_tls_issuer_writer_v1'
           ) AS api_transfer_boundary_intact,
       CASE WHEN o.writer = 'api' THEN NOT EXISTS (
           SELECT FROM public.fugue_meta s WHERE starts_with(s.key, 'tls-issuance/v1/state/')
               AND (s.value::jsonb->>'lease_until')::timestamptz > statement_timestamp() - interval '1 minute'
       ) END AS api_leases_drained
FROM ownership o CROSS JOIN pg_database d
JOIN pg_class m ON m.oid = 'public.fugue_meta'::regclass
JOIN public.fugue_meta p ON p.key = 'tls-issuance/v1/policy'
WHERE d.datname = current_database();

REVOKE ALL ON fugue_tls_issuer.writer_observation_v1 FROM PUBLIC;

CREATE OR REPLACE FUNCTION fugue_tls_issuer.worker_peer_observation_v1(p_address inet)
RETURNS boolean LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $peer$
    SELECT EXISTS (
        SELECT FROM pg_stat_activity
        WHERE datname=current_database()
          AND usename='fugue_tls_issuer_worker'
          AND backend_type='client backend'
          AND client_addr=p_address
    )
$peer$;
REVOKE ALL ON FUNCTION fugue_tls_issuer.worker_peer_observation_v1(inet) FROM PUBLIC;
COMMIT;
