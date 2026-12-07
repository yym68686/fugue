-- Both entry points bind to the same private, locked source identity that
-- the installer uses. The authorizer needs the three signed artifacts to
-- reproduce the envelope, but has no access to the artifact catalog.
CREATE FUNCTION fugue_platform_ownership.read_route_projection_authorization_v1(
    wanted_release text, wanted_version bigint, wanted_fence bigint)
RETURNS TABLE(observed_at timestamptz, source_sha bytea, artifacts jsonb)
LANGUAGE sql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $authorization_source$
    SELECT transaction_timestamp(), input.source_sha, (
        SELECT jsonb_agg(jsonb_build_object(
            'id', a.id, 'artifact_kind', a.artifact_kind, 'scope', a.scope_json, 'scope_key', a.scope_key,
            'schema_version', a.schema_version, 'generation', a.generation,
            'generation_sequence', a.generation_sequence, 'status', a.status, 'content_hash', a.content_hash,
            'content', COALESCE(a.content_json, content.content_json),
            'compatibility_floor', a.compatibility_floor, 'metadata', a.metadata_json,
            'created_by_type', a.created_by_type, 'created_by_id', a.created_by_id,
            'provenance', a.provenance_json) ORDER BY required.position)
        FROM unnest(ARRAY[input.policy_id,input.dns_id,input.static_id]) WITH ORDINALITY AS required(id,position)
        JOIN public.fugue_platform_artifacts a ON a.id=required.id
        LEFT JOIN public.fugue_platform_artifact_contents content ON content.content_hash=a.content_ref_hash
            AND content.content_kind='platform-artifact-v1'
    )
    FROM fugue_platform_ownership.route_projection_install_source_v1(wanted_release,wanted_version,wanted_fence) input
    WHERE current_setting('transaction_isolation')='repeatable read'
      AND current_setting('transaction_read_only')='off'
$authorization_source$;

CREATE FUNCTION fugue_platform_ownership.authorize_route_projection_v1(
    wanted_release text, wanted_version bigint, wanted_fence bigint,
    wanted_source bytea, body_hash bytea, signature_hash bytea)
RETURNS boolean LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $authorize$
DECLARE current_source bytea;
BEGIN
    IF current_setting('transaction_isolation') <> 'repeatable read'
       OR wanted_source IS NULL OR octet_length(wanted_source) <> 32
       OR body_hash IS NULL OR octet_length(body_hash) <> 32
       OR signature_hash IS NULL OR octet_length(signature_hash) <> 32
       OR NOT pg_try_advisory_xact_lock(hashtextextended('fugue/platform-route-projection-authorization/v1',0)) THEN
        RETURN false;
    END IF;
    SELECT input.source_sha INTO current_source
    FROM fugue_platform_ownership.route_projection_install_source_v1(wanted_release,wanted_version,wanted_fence) input;
    IF NOT FOUND OR current_source IS DISTINCT FROM wanted_source THEN
        RETURN false;
    END IF;
    INSERT INTO fugue_platform_ownership.route_projection_install_intent AS old
        (singleton,body_sha,signature_sha,source_sha,expires_at)
    VALUES (true,body_hash,signature_hash,current_source,clock_timestamp()+interval '90 seconds')
    ON CONFLICT (singleton) DO UPDATE SET
        body_sha=excluded.body_sha, signature_sha=excluded.signature_sha,
        source_sha=excluded.source_sha, expires_at=excluded.expires_at
    WHERE old.expires_at <= clock_timestamp() OR
        (old.body_sha=excluded.body_sha AND old.signature_sha=excluded.signature_sha AND old.source_sha=excluded.source_sha);
    RETURN FOUND;
END
$authorize$;

REVOKE ALL ON FUNCTION
    fugue_platform_ownership.read_route_projection_authorization_v1(text,bigint,bigint),
    fugue_platform_ownership.authorize_route_projection_v1(text,bigint,bigint,bytea,bytea,bytea)
FROM PUBLIC;
