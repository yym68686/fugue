-- Install through the privileged release lane. A standby worker can observe
-- ownership and policy, and only the active worker can read or update leases.
BEGIN;
SET LOCAL statement_timeout = '5s';
SET LOCAL lock_timeout = '250ms';

CREATE SCHEMA IF NOT EXISTS fugue_tls_issuer;
REVOKE ALL ON SCHEMA fugue_tls_issuer FROM PUBLIC;

DO $ownership$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_namespace n JOIN pg_roles r ON r.oid = n.nspowner
        WHERE n.nspname = 'fugue_tls_issuer' AND r.rolname = CURRENT_USER AND r.rolsuper
    ) OR EXISTS (
        SELECT 1 FROM pg_namespace n,
            LATERAL aclexplode(COALESCE(n.nspacl, acldefault('n', n.nspowner))) a
        WHERE n.nspname = 'fugue_tls_issuer' AND a.privilege_type = 'CREATE' AND a.grantee <> n.nspowner
    ) THEN
        RAISE EXCEPTION 'TLS issuance requires an administrator-owned namespace';
    END IF;
END
$ownership$;

CREATE OR REPLACE FUNCTION fugue_tls_issuer.writer_v1()
RETURNS text
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
    SELECT COALESCE((SELECT value FROM public.fugue_meta WHERE key = 'tls-issuance/v1/writer'), 'api')
$function$;

CREATE OR REPLACE FUNCTION fugue_tls_issuer.policy_v1()
RETURNS jsonb
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
    SELECT value::jsonb FROM public.fugue_meta WHERE key = 'tls-issuance/v1/policy'
$function$;

CREATE OR REPLACE FUNCTION fugue_tls_issuer.state_key_v1(p_directory text, p_host text)
RETURNS text
LANGUAGE sql IMMUTABLE STRICT SET search_path = pg_catalog
AS $function$
    SELECT 'tls-issuance/v1/state/' || encode(sha256(convert_to(p_directory, 'UTF8') ||
        decode('00', 'hex') || convert_to(p_host, 'UTF8')), 'hex')
$function$;

CREATE OR REPLACE FUNCTION fugue_tls_issuer.policy_host_v1(p_directory text, p_host text, p_account boolean)
RETURNS boolean
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
    SELECT COALESCE((p->>'enabled')::boolean AND p->>'directory_url' = p_directory AND
        ((p_account AND p_host = 'account') OR EXISTS (
            SELECT FROM jsonb_array_elements(p->'domains') d
            WHERE d->>'hostname' = p_host AND d->>'mode' IN ('http-01', 'dns-01')
        )), false)
    FROM (SELECT fugue_tls_issuer.policy_v1() AS p) policy
$function$;

-- Lock order matches the Go transaction: writer, policy, then state.
-- A transaction may hold the locks only while running a local state callback.
CREATE OR REPLACE FUNCTION fugue_tls_issuer.state_v1(p_directory text, p_host text, p_lock boolean)
RETURNS TABLE(admitted boolean, state text)
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
DECLARE
    k text := fugue_tls_issuer.state_key_v1(p_directory, p_host);
BEGIN
    IF k IS NULL OR (p_lock AND (
        NOT pg_try_advisory_xact_lock_shared(hashtextextended('tls-issuance/v1/writer', 0)) OR
        NOT pg_try_advisory_xact_lock_shared(hashtextextended('tls-issuance/v1/policy', 0)) OR
        NOT pg_try_advisory_xact_lock(hashtextextended(k, 0))
    )) OR fugue_tls_issuer.writer_v1() <> 'worker' OR
        NOT fugue_tls_issuer.policy_host_v1(p_directory, p_host, true) THEN
        RETURN QUERY SELECT false, NULL::text;
        RETURN;
    END IF;
    RETURN QUERY SELECT true, (SELECT m.value FROM public.fugue_meta m WHERE m.key = k);
END
$function$;

CREATE OR REPLACE FUNCTION fugue_tls_issuer.save_state_v1(p_directory text, p_host text, p_before text, p_after text)
RETURNS boolean
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
DECLARE
    previous text;
    allowed boolean;
BEGIN
    IF p_after IS NULL OR octet_length(p_after) > 1048576 OR jsonb_typeof(p_after::jsonb) <> 'object' THEN
        RAISE EXCEPTION 'invalid TLS issuance state';
    END IF;
    SELECT admitted, state INTO allowed, previous FROM fugue_tls_issuer.state_v1(p_directory, p_host, true);
    IF NOT allowed OR previous IS DISTINCT FROM p_before THEN
        RETURN false;
    END IF;
    INSERT INTO public.fugue_meta (key, value, updated_at)
    VALUES (fugue_tls_issuer.state_key_v1(p_directory, p_host), p_after, clock_timestamp())
    ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = EXCLUDED.updated_at;
    RETURN true;
END
$function$;

-- Match the store's deleted phase and compatibility check for old tombstones.
CREATE OR REPLACE FUNCTION fugue_tls_issuer.app_live_v1(p_name text, p_spec jsonb, p_status jsonb)
RETURNS boolean
LANGUAGE sql IMMUTABLE SET search_path = pg_catalog
AS $function$
    SELECT lower(btrim(COALESCE(p_status->>'phase', ''))) <> 'deleted' AND NOT (
        btrim(regexp_replace(lower(p_name COLLATE "C"), '[^a-z0-9]+', '-', 'g'), '-') ~ '-deleted(-|$)'
        AND COALESCE((p_spec->>'replicas')::integer, 0) <= 0
        AND COALESCE((p_status->>'current_replicas')::integer, 0) <= 0
        AND btrim(COALESCE(p_status->>'current_runtime_id', '')) = ''
    )
$function$;

CREATE OR REPLACE FUNCTION fugue_tls_issuer.domain_v1(p_host text, p_app text, p_tenant text)
RETURNS TABLE(project_id text, cert_app text, cert_tenant text, certificate_pem text, private_key_pem text, sha text)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
    SELECT a.project_id, c.app_id, c.tenant_id,
           CASE WHEN c.app_id = p_app AND c.tenant_id = p_tenant THEN c.certificate_pem END,
           CASE WHEN c.app_id = p_app AND c.tenant_id = p_tenant THEN c.private_key_pem END,
           c.certificate_sha256
    FROM public.fugue_app_domains d
    JOIN public.fugue_apps a ON a.id = d.app_id AND a.tenant_id = d.tenant_id
    LEFT JOIN public.fugue_edge_tls_certificates c ON lower(c.hostname) = lower(d.hostname)
    WHERE fugue_tls_issuer.writer_v1() = 'worker' AND d.hostname = p_host AND d.app_id = p_app
        AND d.tenant_id = p_tenant AND d.status = 'verified'
        AND fugue_tls_issuer.app_live_v1(a.name, a.spec_json, a.status_json)
        AND EXISTS (
            SELECT FROM (SELECT fugue_tls_issuer.policy_v1() AS p) policy,
                LATERAL jsonb_array_elements(p->'domains') entry
            WHERE (p->>'enabled')::boolean AND entry->>'hostname' = p_host
                AND entry->>'app_id' = p_app AND entry->>'tenant_id' = p_tenant
                AND entry->>'mode' IN ('http-01', 'dns-01')
        )
$function$;

CREATE OR REPLACE FUNCTION fugue_tls_issuer.admit_effect_v1(
    p_directory text, p_generation bigint, p_issuer text, p_host text, p_app text,
    p_tenant text, p_mode text, p_zone text, p_attempt text
)
RETURNS boolean
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
DECLARE
    k text := fugue_tls_issuer.state_key_v1(p_directory, p_host);
    policy jsonb;
    state jsonb;
BEGIN
    IF k IS NULL OR p_attempt IS NULL OR p_attempt = '' OR
        NOT pg_try_advisory_xact_lock_shared(hashtextextended('tls-issuance/v1/writer', 0)) OR
        NOT pg_try_advisory_xact_lock_shared(hashtextextended('tls-issuance/v1/policy', 0)) OR
        NOT pg_try_advisory_xact_lock_shared(hashtextextended(k, 0)) OR
        fugue_tls_issuer.writer_v1() <> 'worker' THEN
        RETURN false;
    END IF;
    policy := fugue_tls_issuer.policy_v1();
    SELECT m.value::jsonb INTO state FROM public.fugue_meta m WHERE m.key = k;
    IF (policy->>'enabled')::boolean IS DISTINCT FROM true OR
        (policy->>'generation')::bigint IS DISTINCT FROM p_generation OR
        policy->>'issuer_id' IS DISTINCT FROM p_issuer OR policy->>'directory_url' IS DISTINCT FROM p_directory OR
        state->>'owner' IS DISTINCT FROM p_attempt OR
        NOT COALESCE((state->>'lease_until')::timestamptz > clock_timestamp(), false) OR NOT EXISTS (
            SELECT FROM jsonb_array_elements(policy->'domains') d
            WHERE d->>'hostname' = p_host AND d->>'app_id' = p_app AND d->>'tenant_id' = p_tenant
                AND d->>'mode' = p_mode AND p_mode IN ('http-01', 'dns-01')
                AND COALESCE(d->>'dns_zone', '') = p_zone
        ) THEN
        RETURN false;
    END IF;
    RETURN true;
END
$function$;

CREATE OR REPLACE FUNCTION fugue_tls_issuer.publish_v1(
    p_directory text, p_generation bigint, p_issuer text, p_host text, p_app text,
    p_tenant text, p_mode text, p_zone text, p_attempt text, p_project text, p_expected text,
    p_cert text, p_key text, p_sha text, p_not_after timestamptz
)
RETURNS boolean
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog SET lock_timeout = '250ms'
AS $function$
DECLARE
    instant timestamptz := clock_timestamp();
BEGIN
    IF p_expected IS NULL OR p_cert IS NULL OR p_cert = '' OR p_key IS NULL OR p_key = '' OR p_sha IS NULL OR p_sha = '' OR
        octet_length(p_cert) > 1048576 OR octet_length(p_key) > 16384 OR p_not_after IS NULL OR p_not_after <= instant OR
        NOT fugue_tls_issuer.admit_effect_v1(p_directory, p_generation, p_issuer, p_host, p_app, p_tenant, p_mode, p_zone, p_attempt) THEN
        RETURN false;
    END IF;
    PERFORM FROM public.fugue_apps WHERE id = p_app AND tenant_id = p_tenant AND project_id = p_project
      AND fugue_tls_issuer.app_live_v1(name, spec_json, status_json) FOR SHARE;
    IF NOT FOUND THEN
        RETURN false;
    END IF;
    PERFORM FROM public.fugue_app_domains WHERE hostname = p_host AND app_id = p_app
      AND tenant_id = p_tenant AND status = 'verified' FOR SHARE;
    IF NOT FOUND THEN
        RETURN false;
    END IF;
    INSERT INTO public.fugue_edge_tls_certificates AS c
        (hostname, tenant_id, app_id, certificate_pem, private_key_pem, metadata_json, issuer_storage,
         certificate_sha256, not_after, uploaded_by_edge_id, uploaded_by_edge_group_id, created_at, updated_at)
    SELECT p_host, p_tenant, p_app, p_cert, p_key, '{}', 'fugue-central-acme', p_sha, p_not_after, '', '', instant, instant
    WHERE p_expected = '' OR EXISTS (SELECT FROM public.fugue_edge_tls_certificates WHERE hostname = p_host)
    ON CONFLICT (hostname) DO UPDATE SET certificate_pem = EXCLUDED.certificate_pem, private_key_pem = EXCLUDED.private_key_pem,
        metadata_json = EXCLUDED.metadata_json, issuer_storage = EXCLUDED.issuer_storage,
        certificate_sha256 = EXCLUDED.certificate_sha256, not_after = EXCLUDED.not_after,
        uploaded_by_edge_id = '', uploaded_by_edge_group_id = '',
        updated_at = CASE WHEN c.certificate_sha256 = p_sha THEN c.updated_at ELSE EXCLUDED.updated_at END
    WHERE c.tenant_id = p_tenant AND c.app_id = p_app AND (c.certificate_sha256 = p_sha OR
        (p_expected <> '' AND c.certificate_sha256 = p_expected AND (c.not_after IS NULL OR c.not_after <= instant OR p_not_after > c.not_after)));
    RETURN FOUND;
END
$function$;

CREATE OR REPLACE FUNCTION fugue_tls_issuer.proof_v1(
    p_directory text, p_generation bigint, p_issuer text, p_host text, p_app text,
    p_tenant text, p_zone text, p_attempt text, p_value text, p_expires timestamptz, p_previous timestamptz
)
RETURNS TABLE(challenge_id text, challenge_created_at timestamptz, challenge_updated_at timestamptz)
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog SET lock_timeout = '250ms'
AS $function$
DECLARE
    proof_name text := '_acme-challenge.' || p_host;
    proof_id text;
    instant timestamptz := clock_timestamp();
BEGIN
    IF p_value IS NULL OR p_value !~ '^[A-Za-z0-9_-]{43}$' OR
        NOT fugue_tls_issuer.admit_effect_v1(p_directory, p_generation, p_issuer, p_host, p_app, p_tenant, 'dns-01', p_zone, p_attempt) THEN
        RETURN;
    END IF;
    proof_id := 'dnsacme_' || left(encode(sha256(convert_to(p_zone, 'UTF8') || decode('00', 'hex') ||
        convert_to(proof_name, 'UTF8') || decode('00', 'hex') || convert_to(p_value, 'UTF8')), 'hex'), 20);
    IF p_previous IS NOT NULL THEN
        RETURN QUERY DELETE FROM public.fugue_dns_acme_challenges c
        WHERE c.id = proof_id AND c.updated_at = p_previous AND c.zone = p_zone AND c.name = proof_name
           AND c.owner = p_issuer AND c.created_by = 'tls-issuer'
        RETURNING c.id, c.created_at, c.updated_at;
        RETURN;
    END IF;
    IF p_expires IS NULL OR p_expires <= instant OR p_expires > instant + interval '30 minutes' THEN
        RETURN;
    END IF;
    PERFORM FROM public.fugue_app_domains WHERE hostname = p_host AND app_id = p_app
        AND tenant_id = p_tenant AND status = 'verified' FOR SHARE;
    IF NOT FOUND THEN
        RETURN;
    END IF;
    PERFORM FROM public.fugue_dns_zones WHERE zone_name = p_zone AND tenant_id = p_tenant
        AND status = 'active' AND delegation_status = 'ready' FOR SHARE;
    IF NOT FOUND THEN
        RETURN;
    END IF;
    RETURN QUERY INSERT INTO public.fugue_dns_acme_challenges AS c
       (id, zone, name, value, ttl, owner, created_by, expires_at, created_at, updated_at)
    VALUES (proof_id, p_zone, proof_name, p_value, 30, p_issuer, 'tls-issuer', p_expires, instant, instant)
    ON CONFLICT (id) DO UPDATE SET expires_at = EXCLUDED.expires_at,
        updated_at = GREATEST(EXCLUDED.updated_at, c.updated_at + interval '1 microsecond'), owner = EXCLUDED.owner
    WHERE c.created_by = 'tls-issuer'
    RETURNING c.id, c.created_at, c.updated_at;
END
$function$;

REVOKE ALL ON ALL FUNCTIONS IN SCHEMA fugue_tls_issuer FROM PUBLIC;
COMMIT;
