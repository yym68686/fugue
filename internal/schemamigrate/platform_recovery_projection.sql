BEGIN;
SET LOCAL statement_timeout = '5s';
SET LOCAL lock_timeout = '250ms';

CREATE TABLE fugue_platform_ownership.route_projection (
    singleton boolean PRIMARY KEY CHECK (singleton),
    release_id text NOT NULL CHECK (length(release_id) BETWEEN 1 AND 128),
    release_version bigint NOT NULL CHECK (release_version > 0),
    release_fence bigint NOT NULL CHECK (release_fence > 0),
    policy_id text NOT NULL CHECK (length(policy_id) BETWEEN 1 AND 128),
    policy_digest text NOT NULL CHECK (policy_digest ~ '^sha256:[a-f0-9]{64}$'),
    policy_provenance jsonb NOT NULL,
    dns_policy_id text NOT NULL CHECK (length(dns_policy_id) BETWEEN 1 AND 128),
    dns_policy_digest text NOT NULL CHECK (dns_policy_digest ~ '^sha256:[a-f0-9]{64}$'),
    dns_policy_provenance jsonb NOT NULL,
    static_intent_id text NOT NULL CHECK (length(static_intent_id) BETWEEN 1 AND 128),
    static_intent_digest text NOT NULL CHECK (static_intent_digest ~ '^sha256:[a-f0-9]{64}$'),
    static_intent_provenance jsonb NOT NULL,
    body bytea NOT NULL CHECK (octet_length(body) BETWEEN 1 AND 262144),
    signature bytea NOT NULL CHECK (octet_length(signature) = 64)
);
REVOKE ALL ON fugue_platform_ownership.route_projection FROM PUBLIC;

-- The envelope is usable only with the exact active release, fence and
-- artifact references. The Guardian independently verifies the signature
-- and compares its signed binding to the actual joined database identity.
CREATE FUNCTION fugue_platform_ownership.read_route_projection_v1()
RETURNS TABLE(body bytea, signature bytea, release_id text, release_version bigint, release_fence bigint,
              policy_id text, policy_digest text, dns_policy_digest text, static_intent_digest text)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog
AS $read$
    SELECT p.body,p.signature,r.id,r.version,r.fencing_token,a.id,a.content_hash,d.content_hash,s.content_hash
    FROM fugue_platform_ownership.route_projection p
    JOIN public.fugue_platform_release_lanes l ON l.lane_key='policy_snapshot|platform-config-producer|shadow'
        AND l.active_release_id=p.release_id AND l.fencing_token=p.release_fence AND NOT l.frozen
    JOIN public.fugue_platform_artifact_releases r ON r.id=l.active_release_id AND r.lane_key=l.lane_key
        AND r.version=p.release_version AND r.fencing_token=l.fencing_token AND r.artifact_id=p.policy_id
        AND r.artifact_kind='policy_snapshot' AND r.scope_key='platform-config-producer'
        AND r.release_channel='shadow' AND r.status='active'
    JOIN public.fugue_platform_artifacts a ON a.id=r.artifact_id
        AND a.content_hash=p.policy_digest AND a.provenance_json=p.policy_provenance
        AND a.generation=r.generation AND a.artifact_kind='policy_snapshot'
        AND a.scope_key=r.scope_key AND a.status='validated'
    JOIN public.fugue_platform_artifacts d ON d.id=p.dns_policy_id
        AND d.content_hash=p.dns_policy_digest AND d.provenance_json=p.dns_policy_provenance
        AND d.artifact_kind='policy_snapshot' AND d.scope_key='global' AND d.status='validated'
    JOIN public.fugue_platform_artifacts s ON s.id=p.static_intent_id
        AND s.content_hash=p.static_intent_digest AND s.provenance_json=p.static_intent_provenance
        AND s.artifact_kind='platform_intent' AND s.scope_key='global' AND s.status='validated'
$read$;

-- The caller has no SELECT on the node table. Restrict the read to node IDs
-- named in the current projection. Only the release installer can store
-- a projection; a corrupt or unauthorized body must not reach this reader.
CREATE FUNCTION fugue_platform_ownership.read_route_node_v1(p_node text)
RETURNS TABLE(id text, edge_group_id text, public_ipv4 text, status text, healthy boolean, draining boolean,
              caddy_route_count integer, caddy_last_error text, last_seen_at timestamptz, last_heartbeat_at timestamptz)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog
AS $read$
    SELECT n.id,n.edge_group_id,n.public_ipv4,n.status,n.healthy,n.draining,n.caddy_route_count,
        CASE WHEN btrim(n.caddy_last_error)='' THEN '' ELSE 'error' END,n.last_seen_at,n.last_heartbeat_at
    FROM public.fugue_edge_nodes n
    WHERE n.id=p_node AND EXISTS (
        SELECT FROM fugue_platform_ownership.read_route_projection_v1() p
        CROSS JOIN LATERAL jsonb_array_elements(NULLIF(convert_from(p.body,'UTF8')::jsonb->'route_holds','null'::jsonb)) AS h
        WHERE h->>'edge_id'=n.id
    )
$read$;

REVOKE ALL ON FUNCTION fugue_platform_ownership.read_route_projection_v1(),
    fugue_platform_ownership.read_route_node_v1(text) FROM PUBLIC;
COMMIT;
