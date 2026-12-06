-- Additive, inert capability. Neither the live executor nor any grant,
-- foreground write, workspace location, or existing transfer is changed.
CREATE SCHEMA fugue_workspace_upload_origin;

CREATE TABLE fugue_workspace_upload_origin.uploads (
    transfer_id text NOT NULL REFERENCES public.fugue_data_transfers(id) ON DELETE CASCADE,
    object_key text COLLATE "C" NOT NULL CHECK (octet_length(object_key) BETWEEN 1 AND 1024),
    upload_id text COLLATE "C" NOT NULL CHECK (octet_length(upload_id) BETWEEN 1 AND 1024),
    placement_sha256 text COLLATE "C" NOT NULL CHECK (placement_sha256 ~ '^[0-9a-f]{64}$'),
    CHECK (octet_length(transfer_id) BETWEEN 1 AND 128),
    PRIMARY KEY (transfer_id,object_key,upload_id)
);

-- Record immediately after updating the exact plan version in the SAME
-- transaction. The placement commitment must come from the client that
-- opened the upload, never from a later lookup of the workspace's backend.
-- Managed and single-part blobs have no multipart origin. Historical
-- handles are not inferred, and a commitment can never be replaced here.
CREATE FUNCTION fugue_workspace_upload_origin.record_v1(
    p_id text,p_updated timestamptz,p_uploads jsonb)
RETURNS boolean
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog
AS $function$
DECLARE
    plan jsonb;
BEGIN
    IF p_id IS NULL OR octet_length(p_id) NOT BETWEEN 1 AND 128
       OR p_updated IS NULL OR jsonb_typeof(p_uploads) IS DISTINCT FROM 'array' THEN
        RETURN false;
    END IF;
    SELECT d.plan_blobs_json INTO plan FROM public.fugue_data_transfers d
    WHERE d.id=p_id AND d.updated_at=p_updated AND d.direction='upload'
      AND d.status IN ('planned','running') AND d.target<>''
    FOR UPDATE;
    IF NOT FOUND OR jsonb_typeof(plan) IS DISTINCT FROM 'array' THEN
        RETURN false;
    END IF;
    -- Validate the whole batch before inserting any row. Expand the plan
    -- once; a plan can contain many files and many multipart handles.
    IF EXISTS (
        WITH planned AS (
            SELECT b->>'object_key' AS object_key,b->>'upload_id' AS upload_id
            FROM jsonb_array_elements(plan) b WHERE b->>'upload_mode'='multipart'
        )
        SELECT FROM jsonb_array_elements(p_uploads) u
        LEFT JOIN planned p ON p.object_key COLLATE "C"=u->>'object_key'
            AND p.upload_id COLLATE "C"=u->>'upload_id'
        LEFT JOIN fugue_workspace_upload_origin.uploads prior ON prior.transfer_id=p_id
            AND prior.object_key=u->>'object_key' AND prior.upload_id=u->>'upload_id'
        WHERE p.upload_id IS NULL
            OR jsonb_typeof(u->'object_key') IS DISTINCT FROM 'string'
            OR jsonb_typeof(u->'upload_id') IS DISTINCT FROM 'string'
            OR jsonb_typeof(u->'placement_sha256') IS DISTINCT FROM 'string'
            OR octet_length(u->>'object_key') NOT BETWEEN 1 AND 1024
            OR octet_length(u->>'upload_id') NOT BETWEEN 1 AND 1024
            OR (u->>'placement_sha256') COLLATE "C" !~ '^[0-9a-f]{64}$'
            OR (prior.upload_id IS NOT NULL AND prior.placement_sha256<>u->>'placement_sha256')
    ) OR EXISTS (
        SELECT FROM jsonb_array_elements(p_uploads) u
        GROUP BY (u->>'object_key') COLLATE "C",(u->>'upload_id') COLLATE "C"
        HAVING count(DISTINCT (u->>'placement_sha256') COLLATE "C")>1
    ) THEN
        RETURN false;
    END IF;
    INSERT INTO fugue_workspace_upload_origin.uploads(transfer_id,object_key,upload_id,placement_sha256)
    SELECT p_id,u->>'object_key',u->>'upload_id',u->>'placement_sha256' FROM jsonb_array_elements(p_uploads) u
    ON CONFLICT (transfer_id,object_key,upload_id) DO NOTHING;
    RETURN true;
END
$function$;

-- Only an executing, claimed worker on the lock-owning session can read one
-- exact still-pending handle, and then only its non-secret commitment.
CREATE FUNCTION fugue_workspace_upload_origin.resolve_v1(
    p_job text,p_version timestamptz,p_token uuid,p_id text,p_canceled timestamptz,p_key text,p_upload text)
RETURNS text
LANGUAGE sql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
    SELECT u.placement_sha256
    FROM fugue_workspace_upload_origin.uploads u
    JOIN public.fugue_data_transfers d ON d.id=u.transfer_id
    WHERE fugue_workspace_transfer_expiry.claim_v1(p_job,p_version,p_token,true)
      AND d.id=p_id AND d.updated_at=p_canceled AND d.direction='upload'
      AND d.status='canceled' AND d.error_code='idle_retired'
      AND u.object_key=p_key AND u.upload_id=p_upload
      AND d.plan_blobs_json @> jsonb_build_array(jsonb_build_object(
          'object_key',p_key,'upload_id',p_upload,'upload_mode','multipart'))
$function$;

REVOKE ALL ON SCHEMA fugue_workspace_upload_origin FROM PUBLIC;
REVOKE ALL ON ALL TABLES IN SCHEMA fugue_workspace_upload_origin FROM PUBLIC;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA fugue_workspace_upload_origin FROM PUBLIC;
