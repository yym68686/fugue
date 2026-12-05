-- Installation alone neither grants a login any privileges nor transfers the
-- Passive ASN writer. The release lane must grant only the entry points that
-- the exact Worker uses after verifying its production and rollback images.
BEGIN;
SET LOCAL search_path = pg_catalog;
SET LOCAL lock_timeout = '250ms';

CREATE SCHEMA IF NOT EXISTS fugue_passive_asn;
REVOKE ALL ON SCHEMA fugue_passive_asn FROM PUBLIC;

-- The immutable Kubernetes trial journal UID is never reused. Closing an
-- attempt before its first grant commits leaves a durable rejection marker.
-- Installing or replaying this schema changes no privileges or writer state.
CREATE TABLE IF NOT EXISTS fugue_passive_asn.comparison_trial_acl (
    journal_uid uuid PRIMARY KEY,
    secret_uid uuid NOT NULL,
    reader_role name NOT NULL,
    closed boolean NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS comparison_trial_acl_one_open
    ON fugue_passive_asn.comparison_trial_acl (reader_role) WHERE NOT closed;
REVOKE ALL ON TABLE fugue_passive_asn.comparison_trial_acl FROM PUBLIC;

-- Derived from the verified route inventory, never consumed as routing input.
CREATE TABLE IF NOT EXISTS fugue_passive_asn.route_inventory (
    singleton boolean PRIMARY KEY CHECK (singleton),
    activation_generation bigint NOT NULL CHECK (activation_generation > 0),
    observed_at timestamptz NOT NULL,
    nodes jsonb NOT NULL CHECK (jsonb_typeof(nodes) = 'array'
        AND jsonb_array_length(nodes) <= 32 AND octet_length(nodes::text) <= 65536)
);
REVOKE ALL ON TABLE fugue_passive_asn.route_inventory FROM PUBLIC;

-- Keep legacy observations separate so an older publisher can still write
-- its original table without ever making that row readable as legacy input.
CREATE TABLE IF NOT EXISTS fugue_passive_asn.legacy_route_inventory
    (LIKE fugue_passive_asn.route_inventory INCLUDING ALL);
REVOKE ALL ON TABLE fugue_passive_asn.legacy_route_inventory FROM PUBLIC;

CREATE OR REPLACE FUNCTION fugue_passive_asn.route_inventory_v1()
RETURNS TABLE(nodes jsonb)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
    SELECT i.nodes FROM fugue_passive_asn.route_inventory i
    JOIN public.fugue_edge_activation a ON a.singleton = i.singleton
        AND a.generation = i.activation_generation
        AND a.state_json->>'route_authority' = 'active-epoch'
    WHERE i.observed_at BETWEEN statement_timestamp()-interval '45 seconds' AND statement_timestamp()
    UNION ALL
    SELECT i.nodes FROM fugue_passive_asn.legacy_route_inventory i
    JOIN public.fugue_edge_activation a ON a.singleton = i.singleton
        AND a.generation = i.activation_generation
        AND a.state_json->>'route_authority' = 'legacy'
    WHERE i.observed_at BETWEEN statement_timestamp()-interval '45 seconds' AND statement_timestamp()
$function$;

-- The trusted publisher verifies both HMAC signatures before projecting only
-- the client mappings. The worker needs neither key nor base table privileges.
CREATE TABLE IF NOT EXISTS fugue_passive_asn.client_mapping (
    singleton boolean PRIMARY KEY CHECK (singleton),
    release_id text NOT NULL,
    release_version bigint NOT NULL,
    release_fence bigint NOT NULL,
    gate_id text NOT NULL,
    gate_digest text NOT NULL,
    gate_provenance jsonb NOT NULL,
    source_id text,
    source_digest text,
    source_provenance jsonb,
    observed_at timestamptz NOT NULL,
    policies jsonb NOT NULL CHECK (jsonb_typeof(policies) = 'array'
        AND jsonb_array_length(policies) <= 8 AND octet_length(policies::text) <= 1048576),
    CHECK ((source_id IS NULL AND source_digest IS NULL AND source_provenance IS NULL AND policies = '[]'::jsonb)
        OR (source_id IS NOT NULL AND source_digest IS NOT NULL AND source_provenance IS NOT NULL))
);
REVOKE ALL ON TABLE fugue_passive_asn.client_mapping FROM PUBLIC;

CREATE OR REPLACE FUNCTION fugue_passive_asn.client_mapping_v1()
RETURNS TABLE(policies jsonb)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
    SELECT m.policies FROM fugue_passive_asn.client_mapping m
    JOIN public.fugue_platform_artifact_releases r ON r.id=m.release_id
        AND r.version=m.release_version AND r.fencing_token=m.release_fence AND r.artifact_id=m.gate_id
        AND r.artifact_kind='policy_snapshot' AND r.scope_key='platform-config-producer'
        AND r.release_channel='shadow' AND r.status='active'
    JOIN public.fugue_platform_artifacts g ON g.id=m.gate_id
        AND g.content_hash=m.gate_digest AND g.provenance_json=m.gate_provenance AND g.status='validated'
    LEFT JOIN public.fugue_platform_artifacts s ON s.id=m.source_id
        AND s.content_hash=m.source_digest AND s.provenance_json=m.source_provenance AND s.status='validated'
    WHERE (m.source_id IS NULL OR s.id IS NOT NULL)
        AND m.observed_at BETWEEN statement_timestamp()-interval '45 seconds' AND statement_timestamp()
$function$;

-- Read the same bounded authority inventory as the API, but return only the
-- fields needed to match the authenticated DNS consumer and its expectation.
-- Credential identifiers are Pod identities, not bearer tokens.
CREATE OR REPLACE FUNCTION fugue_passive_asn.dns_candidates_v1(p_node text)
RETURNS TABLE(candidates jsonb)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
    WITH admitted AS (
        SELECT 1 FROM fugue_passive_asn.client_mapping_v1() AS m
        WHERE EXISTS (SELECT FROM jsonb_array_elements(m.policies) AS policy
            WHERE policy->>'node_id'=p_node)
    ), bounded AS MATERIALIZED (
        SELECT c.consumer_id,CASE WHEN c.identity_verified AND c.component='dns-server'
            AND c.credential_id LIKE 'kubernetes:%' THEN c.credential_id ELSE '' END AS credential_id,c.component,c.node_id,c.scope_key,
            c.expected_consumer_set_id,c.supported_kinds_json,c.identity_verified,c.last_heartbeat_at,c.updated_at
        FROM public.fugue_platform_consumer_instances c
        WHERE c.artifact_kind='dns_answer_bundle' AND c.node_id=p_node
            AND (c.scope_key='global' OR c.scope_key LIKE 'authority-cell:cell-%')
            AND EXISTS (SELECT FROM admitted)
        ORDER BY c.updated_at DESC,c.consumer_id ASC LIMIT 65
    )
    SELECT COALESCE(jsonb_agg(jsonb_build_object(
        'consumer',jsonb_build_object('consumer_id',c.consumer_id,'credential_id',c.credential_id,
            'component',c.component,'node_id',c.node_id,'scope_key',c.scope_key,
            'expected_consumer_set_id',c.expected_consumer_set_id,'supported_artifact_kinds',c.supported_kinds_json,
            'identity_verified',c.identity_verified,'last_heartbeat_at',c.last_heartbeat_at),
        'expected',CASE WHEN s.id IS NULL THEN NULL ELSE jsonb_build_object(
            'id',s.id,'artifact_kind',s.artifact_kind,'consumers',COALESCE((
                SELECT jsonb_agg(jsonb_build_object('consumer_id',member->>'consumer_id',
                    'component',member->>'component','node_id',member->>'node_id',
                    'authority_id',COALESCE(member->>'authority_id',''),'cohort',member->>'cohort',
                    'heartbeat_freshness_seconds',member->'heartbeat_freshness_seconds'))
                FROM jsonb_array_elements(s.consumers_json) AS member WHERE member->>'consumer_id'=c.consumer_id
            ),'[]'::jsonb)) END
        ) ORDER BY c.updated_at DESC,c.consumer_id ASC),'[]'::jsonb)
    FROM bounded c LEFT JOIN public.fugue_platform_expected_consumer_sets s
        ON c.expected_consumer_set_id=s.id AND s.artifact_kind='dns_answer_bundle'
    HAVING EXISTS (SELECT FROM admitted)
$function$;

CREATE OR REPLACE FUNCTION fugue_passive_asn.owner_v1()
RETURNS text
LANGUAGE sql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
    SELECT COALESCE((SELECT value FROM public.fugue_meta WHERE key='edge-passive-asn-writer/v1'),'api')
$function$;

CREATE OR REPLACE FUNCTION fugue_passive_asn.checkpoint_key_v1()
RETURNS text
LANGUAGE sql IMMUTABLE SET search_path = pg_catalog
AS $function$
    SELECT 'observation/v1/' || encode(sha256(convert_to('edge-passive-asn-comparison/v1','UTF8')),'hex')
$function$;

-- Read back ownership and committed time even while the worker is in standby.
-- No classification payload or raw checkpoint leaves the database here.
CREATE OR REPLACE FUNCTION fugue_passive_asn.progress_v1()
RETURNS TABLE(owner text, observed_at timestamptz)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
    SELECT fugue_passive_asn.owner_v1(),
        (SELECT NULLIF(m.value::jsonb->>'observed_at','')::timestamptz
         FROM public.fugue_meta m WHERE m.key=fugue_passive_asn.checkpoint_key_v1())
$function$;

-- One bounded witness from the same committed checkpoint as the API's
-- observations. Do not expose retained pairs, cohorts or the raw checkpoint.
CREATE OR REPLACE FUNCTION fugue_passive_asn.classification_witness_v1()
RETURNS jsonb
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
    WITH checkpoint AS MATERIALIZED (
        SELECT CASE WHEN octet_length(m.value)<=4194304 THEN m.value::jsonb END AS doc
        FROM public.fugue_meta m WHERE m.key=fugue_passive_asn.checkpoint_key_v1()
    )
    SELECT jsonb_strip_nulls(jsonb_build_object('version',w->'version','observed_at',w->'observed_at',
        'mapping',w->'mapping','policy',w->'policy','ris_digest',w->'ris_digest','input',w->'input',
        'output',w->'output','meaningful',w->'meaningful'))
    FROM checkpoint CROSS JOIN LATERAL (SELECT doc->'classification_witness' AS w) AS witness
    WHERE fugue_passive_asn.owner_v1()='api'
      AND jsonb_typeof(w)='object' AND octet_length(w::text)<=1024
      AND w->'version'='1'::jsonb
      AND jsonb_typeof(w->'meaningful')='boolean'
      AND w->'observed_at'=doc->'observed_at'
      AND w->>'observed_at' ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,9})?Z$'
      AND w->>'input' ~ '^sha256:[0-9a-f]{64}$' AND w->>'output' ~ '^sha256:[0-9a-f]{64}$'
      AND w->>'policy' ~ '^sha256:[0-9a-f]{64}$'
      AND ((w->>'mapping'='ripe-ris-v1' AND w->>'ris_digest' ~ '^sha256:[0-9a-f]{64}$')
           OR (w->'mapping'=w->'policy' AND NOT (w ? 'ris_digest')))
$function$;

-- Use the API's scheduler and writer locks, then check the owner from a fresh
-- snapshot. A repeatable-read caller must not be able to use a stale owner
-- snapshot taken before a handoff. Lock order is scheduler, owner, checkpoint.
CREATE OR REPLACE FUNCTION fugue_passive_asn.admit_write_v1()
RETURNS boolean
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog
AS $function$
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'passive ASN writes require read committed isolation';
    END IF;
    IF NOT pg_try_advisory_xact_lock(hashtextextended('edge-passive-asn-comparison/v1',0))
       OR NOT pg_try_advisory_xact_lock_shared(hashtextextended('edge-passive-asn-writer/v1',0)) THEN
        RETURN false;
    END IF;
    RETURN fugue_passive_asn.owner_v1()='observation-worker';
END
$function$;

CREATE OR REPLACE FUNCTION fugue_passive_asn.claim_checkpoint_v1()
RETURNS TABLE(admitted boolean, checkpoint text)
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
DECLARE
    k constant text := fugue_passive_asn.checkpoint_key_v1();
BEGIN
    IF NOT fugue_passive_asn.admit_write_v1()
       OR NOT pg_try_advisory_xact_lock(hashtextextended(k,0)) THEN
        RETURN QUERY SELECT false,NULL::text;
        RETURN;
    END IF;
    RETURN QUERY SELECT true,(SELECT m.value FROM public.fugue_meta m WHERE m.key=k);
END
$function$;

CREATE OR REPLACE FUNCTION fugue_passive_asn.save_checkpoint_v1(p_value text)
RETURNS boolean
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
DECLARE
    k constant text := fugue_passive_asn.checkpoint_key_v1();
BEGIN
    IF NOT fugue_passive_asn.admit_write_v1()
       OR NOT pg_try_advisory_xact_lock(hashtextextended(k,0)) THEN
        RETURN false;
    END IF;
    IF p_value IS NULL OR octet_length(p_value)>16777216 OR jsonb_typeof(p_value::jsonb)<>'object' THEN
        RAISE EXCEPTION 'invalid passive ASN checkpoint';
    END IF;
    INSERT INTO public.fugue_meta(key,value) VALUES(k,p_value)
    ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value,updated_at=now();
    RETURN true;
END
$function$;

CREATE OR REPLACE FUNCTION fugue_passive_asn.samples_v1(p_edges text[],p_since timestamptz,p_before timestamptz,p_limit integer)
RETURNS TABLE(sample jsonb)
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
BEGIN
    IF p_edges IS NULL OR cardinality(p_edges)>32 OR p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 1024
       OR p_since IS NULL OR p_before IS NULL OR NOT isfinite(p_since) OR NOT isfinite(p_before)
       OR p_before<=p_since OR p_before-p_since>interval '30 minutes'
       OR cardinality(p_edges)<>(SELECT count(DISTINCT id) FROM unnest(p_edges) AS edges(id)
                                WHERE octet_length(id) BETWEEN 1 AND 128) THEN
        RAISE EXCEPTION 'invalid passive ASN sample window';
    END IF;
    RETURN QUERY
    SELECT sample_json FROM (
        SELECT edge_id,sample_json,row_number() OVER (PARTITION BY edge_id ORDER BY
            (sample_json->>'source'='public_front_passive_tcp_info_v1') DESC,observed_at DESC,id) AS position
        FROM public.fugue_edge_network_samples
        WHERE edge_id=ANY(p_edges) AND observed_at>=p_since AND observed_at<p_before
          AND sample_json->>'source' IN ('public_front_tcp_info_v1','public_front_passive_tcp_info_v1')
    ) AS observations WHERE position<=p_limit ORDER BY edge_id,position;
END
$function$;

-- Unlike the writer's sample reader, this entry point cannot read another
-- historical hour or an edge outside the currently verified route inventory.
-- Only grant the shadow this entry point. Its caller must use a read-only
-- repeatable-read snapshot for the exact incumbent reference it first read.
CREATE OR REPLACE FUNCTION fugue_passive_asn.classification_samples_v1(
    p_edges text[],p_reference text,p_before timestamptz)
RETURNS TABLE(sample jsonb)
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
DECLARE
    w jsonb;
    reference_at timestamptz;
    cutoff timestamptz;
BEGIN
    IF current_setting('transaction_isolation') <> 'repeatable read'
       OR current_setting('transaction_read_only') <> 'on' THEN
        RAISE EXCEPTION 'Passive ASN shadow samples require a read-only repeatable-read snapshot';
    END IF;
    w := fugue_passive_asn.classification_witness_v1();
    IF w IS NULL OR p_reference IS NULL OR p_reference IS DISTINCT FROM w->>'observed_at'
       OR p_before IS NULL OR NOT isfinite(p_before) OR NOT EXISTS (SELECT 1 FROM fugue_passive_asn.client_mapping_v1()) THEN
        RAISE EXCEPTION 'Passive ASN shadow reference unavailable';
    END IF;
    -- Compare the exact source text above. Cast by truncation, not rounding,
    -- to stop nanoseconds just before a bucket boundary rolling into the next.
    reference_at := regexp_replace(p_reference,'([.][0-9]{6})[0-9]{1,3}Z$','\1Z')::timestamptz;
    IF reference_at NOT BETWEEN statement_timestamp()-interval '6 minutes' AND statement_timestamp() THEN
        RAISE EXCEPTION 'Passive ASN shadow reference is stale';
    END IF;
    cutoff := date_bin(interval '5 minutes',reference_at,'2000-01-01 00:00:00+00');
    IF p_before<>cutoff AND p_before<>cutoff-interval '30 minutes' THEN
        RAISE EXCEPTION 'Passive ASN shadow window not admitted';
    END IF;
    IF p_edges IS NULL OR cardinality(p_edges)>32 OR EXISTS (
        SELECT FROM unnest(p_edges) AS requested(id)
        WHERE NOT EXISTS (
            SELECT FROM fugue_passive_asn.route_inventory_v1() AS inv,
                LATERAL jsonb_array_elements(inv.nodes) AS route(node)
            WHERE node->>'id'=requested.id AND node->'healthy'='true'::jsonb
              AND node->'draining'='false'::jsonb AND node->>'route_bundle_version'<>''
              AND (node->>'public_ipv4'<>'' OR node->>'public_ipv6'<>'')
              AND greatest((node->>'last_heartbeat_at')::timestamptz,(node->>'last_seen_at')::timestamptz,
                           '-infinity'::timestamptz)>=reference_at-interval '90 seconds'
        )) THEN
        RAISE EXCEPTION 'Passive ASN shadow edge not admitted';
    END IF;
    RETURN QUERY SELECT s.sample FROM fugue_passive_asn.samples_v1(p_edges,p_before-interval '30 minutes',p_before,1024) AS s;
END
$function$;

CREATE OR REPLACE FUNCTION fugue_passive_asn.record_samples_v1(p_samples jsonb)
RETURNS boolean
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
DECLARE
    closed constant timestamptz := date_bin(interval '5 minutes',statement_timestamp(),'2000-01-01 00:00:00+00');
BEGIN
    IF NOT fugue_passive_asn.admit_write_v1() THEN RETURN false; END IF;
    IF p_samples IS NULL OR jsonb_typeof(p_samples)<>'array'
       OR octet_length(p_samples::text)>1048576 OR jsonb_array_length(p_samples)>128 OR EXISTS (
        SELECT FROM jsonb_array_elements(p_samples) AS samples(s)
        WHERE NOT COALESCE(
            jsonb_typeof(s)='object' AND s->>'source'='public_front_passive_tcp_info_v1'
            AND s->>'id' ~ '^front_passive_[0-9a-f]{64}$'
            AND octet_length(s->>'edge_id') BETWEEN 1 AND 128
            AND octet_length(s->>'edge_group_id') BETWEEN 1 AND 128
            AND s->>'hostname'='' AND s->>'path_prefix'='' AND s->>'traffic_class'=''
            AND s->>'route_digest'='' AND s->>'bundle_version'='' AND s->>'service_target'=''
            AND s->>'service_rtt_ms' IS NULL AND s->>'service_connect_failed' IS NULL AND s->>'route_witness' IS NULL
            AND jsonb_typeof(s->'client_network'->'backend')='object'
            AND (s->>'observed_at')::timestamptz=(s->'client_network'->>'observed_at')::timestamptz
            AND isfinite((s->>'observed_at')::timestamptz)
            AND (s->>'observed_at')::timestamptz<closed,false)) THEN
        RAISE EXCEPTION 'invalid closed passive ASN Front samples';
    END IF;
    INSERT INTO public.fugue_edge_network_samples(edge_id,id,hostname,observed_at,sample_json)
    SELECT s->>'edge_id',s->>'id','',(s->>'observed_at')::timestamptz,s
    FROM jsonb_array_elements(p_samples) AS samples(s)
    ON CONFLICT(edge_id,id) DO NOTHING;
    RETURN true;
END
$function$;

REVOKE ALL ON ALL FUNCTIONS IN SCHEMA fugue_passive_asn FROM PUBLIC;
COMMIT;
