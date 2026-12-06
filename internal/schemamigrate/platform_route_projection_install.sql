-- The release authority records a short-lived allowance only after verifying
-- the exact envelope and source artifacts. The installer login gets EXECUTE
-- on install_route_projection_v1, never a grant on this table or its inputs.
CREATE TABLE fugue_platform_ownership.route_projection_install_intent (
    singleton boolean PRIMARY KEY CHECK (singleton),
    body_sha bytea NOT NULL CHECK (octet_length(body_sha)=32),
    signature_sha bytea NOT NULL CHECK (octet_length(signature_sha)=32),
    source_sha bytea NOT NULL CHECK (octet_length(source_sha)=32),
    expires_at timestamptz NOT NULL CHECK (isfinite(expires_at))
);
REVOKE ALL ON fugue_platform_ownership.route_projection_install_intent FROM PUBLIC;

-- This private helper pins the exact active source and computes its
-- PostgreSQL-side identity. The release authority can read that identity in
-- the same snapshot in which it verifies the artifacts.
CREATE FUNCTION fugue_platform_ownership.route_projection_install_source_v1(
    wanted_release text, wanted_version bigint, wanted_fence bigint)
RETURNS TABLE(policy_id text, policy_digest text, policy_provenance jsonb,
    dns_id text, dns_digest text, dns_provenance jsonb,
    static_id text, static_digest text, static_provenance jsonb, source_sha bytea)
LANGUAGE sql VOLATILE SET search_path = pg_catalog
AS $source$
    WITH gate AS MATERIALIZED (
        SELECT r.id AS release_id,r.version,r.fencing_token, a.id,a.content_hash,a.provenance_json,
               to_jsonb(a) AS gate_record,a.content_ref_hash,
               COALESCE(a.content_json,(SELECT c.content_json FROM public.fugue_platform_artifact_contents c
                   WHERE c.content_hash=a.content_ref_hash AND c.content_kind='platform-artifact-v1')) AS content
        FROM public.fugue_platform_release_lanes l
        JOIN public.fugue_platform_artifact_releases r ON r.id=l.active_release_id AND r.lane_key=l.lane_key
            AND r.version=wanted_version AND r.fencing_token=l.fencing_token AND r.status='active'
            AND r.artifact_kind=l.artifact_kind AND r.scope_key=l.scope_key AND r.release_channel=l.release_channel
        JOIN public.fugue_platform_artifacts a ON a.id=r.artifact_id AND a.artifact_kind=r.artifact_kind
            AND a.scope_key=r.scope_key AND a.status='validated' AND a.generation=r.generation
        WHERE l.lane_key='policy_snapshot|platform-config-producer|shadow' AND NOT l.frozen
            AND l.artifact_kind='policy_snapshot' AND l.scope_key='platform-config-producer'
            AND l.release_channel='shadow' AND l.active_release_id=wanted_release AND l.fencing_token=wanted_fence
            AND NOT EXISTS (
                SELECT FROM public.fugue_platform_artifact_releases other
                WHERE other.artifact_kind=l.artifact_kind AND other.scope_key=l.scope_key
                  AND other.release_channel=l.release_channel AND other.status='active'
                  AND other.id<>l.active_release_id
            )
        FOR SHARE OF l,r,a NOWAIT
    ), source AS MATERIALIZED (
        SELECT g.*, d.id AS did,d.content_hash AS dhash,d.provenance_json AS dprov,d.content_ref_hash AS dref,
               to_jsonb(d) AS dns_record,
               COALESCE(d.content_json,(SELECT c.content_json FROM public.fugue_platform_artifact_contents c
                   WHERE c.content_hash=d.content_ref_hash AND c.content_kind='platform-artifact-v1')) AS dbody,
               s.id AS sid,s.content_hash AS shash,s.provenance_json AS sprov,s.content_ref_hash AS sref,
               to_jsonb(s) AS static_record,
               COALESCE(s.content_json,(SELECT c.content_json FROM public.fugue_platform_artifact_contents c
                   WHERE c.content_hash=s.content_ref_hash AND c.content_kind='platform-artifact-v1')) AS sbody
        FROM gate g
        JOIN public.fugue_platform_artifacts d ON d.id=g.content->>'dns_policy_artifact_id'
            AND d.content_hash=g.content->>'dns_policy_digest' AND d.status='validated'
            AND d.artifact_kind='policy_snapshot' AND d.scope_key='global'
        JOIN public.fugue_platform_artifacts s ON s.id=g.content->>'static_intent_artifact_id'
            AND s.content_hash=g.content->>'static_intent_digest' AND s.status='validated'
            AND s.artifact_kind='platform_intent' AND s.scope_key='global'
        WHERE g.content->>'target_scope'='global'
        FOR SHARE OF d,s NOWAIT
    ), pinned AS MATERIALIZED (
        SELECT c.content_hash FROM public.fugue_platform_artifact_contents c
        WHERE c.content_hash IN (
            SELECT content_ref_hash FROM source UNION SELECT dref FROM source UNION SELECT sref FROM source
        ) AND c.content_kind='platform-artifact-v1'
        ORDER BY c.content_hash FOR SHARE OF c NOWAIT
    )
    SELECT g.id,g.content_hash,g.provenance_json,g.did,g.dhash,g.dprov,g.sid,g.shash,g.sprov,
        sha256(convert_to(jsonb_build_array(g.release_id,g.version,g.fencing_token,
            g.gate_record-'updated_at',g.content,g.dns_record-'updated_at',g.dbody,g.static_record-'updated_at',g.sbody)::text,'UTF8'))
    FROM source g
    WHERE g.content IS NOT NULL AND g.dbody IS NOT NULL AND g.sbody IS NOT NULL
       AND (g.content_ref_hash IS NULL OR g.content_ref_hash IN (SELECT content_hash FROM pinned))
       AND (g.dref IS NULL OR g.dref IN (SELECT content_hash FROM pinned))
       AND (g.sref IS NULL OR g.sref IN (SELECT content_hash FROM pinned))
$source$;
REVOKE ALL ON FUNCTION fugue_platform_ownership.route_projection_install_source_v1(text,bigint,bigint) FROM PUBLIC;

CREATE FUNCTION fugue_platform_ownership.install_route_projection_v1(projection_body bytea, projection_signature bytea)
RETURNS boolean LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $install$
DECLARE approved fugue_platform_ownership.route_projection_install_intent%ROWTYPE;
DECLARE input record;
DECLARE envelope jsonb;
DECLARE binding jsonb;
DECLARE wanted_release text;
DECLARE wanted_version bigint;
DECLARE wanted_fence bigint;
BEGIN
    IF current_setting('transaction_isolation') <> 'repeatable read' OR
       projection_body IS NULL OR octet_length(projection_body) NOT BETWEEN 1 AND 262144 OR
       projection_signature IS NULL OR octet_length(projection_signature) <> 64 THEN
        RETURN false;
    END IF;
    SELECT * INTO approved FROM fugue_platform_ownership.route_projection_install_intent
    WHERE singleton FOR SHARE NOWAIT;
    IF NOT FOUND OR approved.expires_at <= clock_timestamp() OR
       approved.body_sha IS DISTINCT FROM sha256(projection_body) OR
       approved.signature_sha IS DISTINCT FROM sha256(projection_signature) THEN
        RETURN false;
    END IF;
    envelope := convert_from(projection_body,'UTF8')::jsonb;
    binding := envelope->'binding';
    wanted_release := binding->>'release_id';
    wanted_version := (binding->>'release_version')::bigint;
    wanted_fence := (binding->>'release_fence')::bigint;
    IF envelope->>'schema' IS DISTINCT FROM 'fugue.route-recovery-projection/v1'
       OR wanted_release IS NULL OR length(wanted_release) NOT BETWEEN 1 AND 128
       OR wanted_version IS NULL OR wanted_version < 1 OR wanted_fence IS NULL OR wanted_fence < 1 THEN
        RETURN false;
    END IF;
    SELECT * INTO input FROM fugue_platform_ownership.route_projection_install_source_v1(wanted_release,wanted_version,wanted_fence);
    IF NOT FOUND OR approved.source_sha IS DISTINCT FROM input.source_sha OR
       binding->>'policy_id' IS DISTINCT FROM input.policy_id OR
       binding->>'policy_digest' IS DISTINCT FROM input.policy_digest OR
       binding->>'dns_policy_digest' IS DISTINCT FROM input.dns_digest OR
       binding->>'static_intent_digest' IS DISTINCT FROM input.static_digest THEN
        RETURN false;
    END IF;
    -- Serialize competing installations without making the worker wait.
    IF approved.expires_at <= clock_timestamp() OR NOT pg_try_advisory_xact_lock(
        hashtextextended('fugue/platform-route-projection-install/v1',0)) THEN
        RETURN false;
    END IF;
    INSERT INTO fugue_platform_ownership.route_projection AS installed (
        singleton,release_id,release_version,release_fence,policy_id,policy_digest,policy_provenance,
        dns_policy_id,dns_policy_digest,dns_policy_provenance,static_intent_id,static_intent_digest,
        static_intent_provenance,body,signature
    ) VALUES (true,wanted_release,wanted_version,wanted_fence,input.policy_id,input.policy_digest,input.policy_provenance,
        input.dns_id,input.dns_digest,input.dns_provenance,input.static_id,input.static_digest,
        input.static_provenance,projection_body,projection_signature)
    ON CONFLICT (singleton) DO UPDATE SET
        release_id=excluded.release_id,release_version=excluded.release_version,release_fence=excluded.release_fence,
        policy_id=excluded.policy_id,policy_digest=excluded.policy_digest,policy_provenance=excluded.policy_provenance,
        dns_policy_id=excluded.dns_policy_id,dns_policy_digest=excluded.dns_policy_digest,dns_policy_provenance=excluded.dns_policy_provenance,
        static_intent_id=excluded.static_intent_id,static_intent_digest=excluded.static_intent_digest,
        static_intent_provenance=excluded.static_intent_provenance,body=excluded.body,signature=excluded.signature
    WHERE installed.release_fence < excluded.release_fence;
    IF FOUND THEN RETURN true; END IF;
    RETURN EXISTS (
        SELECT FROM fugue_platform_ownership.read_route_projection_v1() p
        WHERE p.release_id=wanted_release AND p.release_version=wanted_version AND p.release_fence=wanted_fence
            AND p.body=projection_body AND p.signature=projection_signature
    );
END
$install$;
REVOKE ALL ON FUNCTION fugue_platform_ownership.install_route_projection_v1(bytea,bytea) FROM PUBLIC;
