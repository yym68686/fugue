-- Add the worker's cleanup capabilities without changing execution ownership.
BEGIN;
SET LOCAL search_path = pg_catalog;
SET LOCAL lock_timeout = '250ms';

CREATE OR REPLACE FUNCTION fugue_backup_execution.artifact_cleanup_eligible_v1(a public.fugue_backup_artifacts)
RETURNS boolean
LANGUAGE sql STABLE SET search_path = pg_catalog
AS $function$
    SELECT a.status IN ('deleted','expired') AND NOT a.protected
        AND a.deleted_at <= statement_timestamp()-interval '1 hour'
        AND (a.physical_deleted_at IS NULL OR
            (a.kind='longhorn-snapshot' AND COALESCE(a.manifest_json->'metadata'->>'longhorn_cleanup_version','')<>'1'))
        AND NOT EXISTS (SELECT FROM public.fugue_backup_restore_plans p
            WHERE p.artifact_id=a.id AND p.status NOT IN ('succeeded','failed','canceled') AND p.preview_json IS NULL)
        AND NOT EXISTS (SELECT FROM public.fugue_backup_restore_runs r
            WHERE r.artifact_id=a.id AND r.status NOT IN ('succeeded','failed','canceled'))
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_execution.run_cleanup_eligible_v1(r public.fugue_backup_runs)
RETURNS boolean
LANGUAGE sql STABLE SET search_path = pg_catalog
AS $function$
    SELECT r.status IN ('failed','canceled') AND r.orphan_cleanup_at IS NULL
        AND COALESCE(r.finished_at,r.updated_at)<=statement_timestamp()-interval '1 hour'
        AND NOT EXISTS (SELECT FROM public.fugue_backup_artifacts a WHERE a.run_id=r.id)
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_execution.cleanup_artifacts_v1(p_before timestamptz,p_kind text,p_limit integer)
RETURNS SETOF public.fugue_backup_artifacts
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
    SELECT a.* FROM public.fugue_backup_artifacts a
    WHERE fugue_backup_execution.owner_v1()='worker' AND fugue_backup_execution.artifact_cleanup_eligible_v1(a)
        AND a.deleted_at<=p_before AND (p_kind='' OR a.kind=p_kind)
    ORDER BY a.physical_delete_attempted_at NULLS FIRST,a.deleted_at,a.id
    LIMIT greatest(0,least(COALESCE(p_limit,0),100))
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_execution.cleanup_runs_v1(p_before timestamptz,p_limit integer)
RETURNS SETOF public.fugue_backup_runs
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
    SELECT r.* FROM public.fugue_backup_runs r
    WHERE fugue_backup_execution.owner_v1()='worker' AND fugue_backup_execution.run_cleanup_eligible_v1(r)
        AND COALESCE(r.finished_at,r.updated_at)<=p_before
    ORDER BY r.orphan_cleanup_attempted_at NULLS FIRST,COALESCE(r.finished_at,r.updated_at),r.id
    LIMIT greatest(0,least(COALESCE(p_limit,0),100))
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_execution.cleanup_backend_v1(p_kind text,p_id text)
RETURNS TABLE(backend jsonb,secret_id text,credential_revision text,sealed_credential text,needs_envelope boolean)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
    SELECT to_jsonb(b) - 'credentials_json' - 'credential_secret_id' - 'capabilities_json' ||
        jsonb_build_object('capabilities',b.capabilities_json,'credentials',
            jsonb_strip_nulls(jsonb_build_object('access_key_id',b.credentials_json->>'access_key_id'))),
        c.id,encode(sha256(convert_to(c.ciphertext,'UTF8')),'hex'),
        CASE WHEN c.tenant_id IS NOT DISTINCT FROM b.tenant_id
                  AND (b.credential_secret_id='' OR c.id=b.credential_secret_id)
                  AND c.worker_source_sha256=encode(sha256(convert_to(c.ciphertext,'UTF8')),'hex')
             THEN NULLIF(c.worker_ciphertext,'') END,
        c.id IS NOT NULL OR COALESCE(b.credential_secret_id,'')<>''
          OR COALESCE(b.credentials_json->>'secret_access_key','')<>'' OR COALESCE(b.credentials_json->>'token','')<>''
    FROM (
        SELECT a.backend_id,a.tenant_id,a.target_type FROM public.fugue_backup_artifacts a
        WHERE p_kind='artifact' AND a.id=p_id AND fugue_backup_execution.artifact_cleanup_eligible_v1(a)
        UNION ALL
        SELECT r.backend_id,COALESCE(r.tenant_id,r.target_tenant_id),r.target_type FROM public.fugue_backup_runs r
        WHERE p_kind='run' AND r.id=p_id AND fugue_backup_execution.run_cleanup_eligible_v1(r)
    ) candidate
    JOIN public.fugue_backup_backends b ON b.id=candidate.backend_id
    LEFT JOIN public.fugue_backup_backend_secrets c ON c.backend_id=b.id
    WHERE fugue_backup_execution.owner_v1()='worker'
        AND (b.tenant_id IS NULL OR b.tenant_id=candidate.tenant_id OR
            (candidate.tenant_id IS NULL AND candidate.target_type IN ('control-plane-db','registry','platform-component')))
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_execution.record_artifact_cleanup_v1(p_id text,p_attempted timestamptz,p_error text)
RETURNS boolean
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
BEGIN
    IF p_attempted IS NULL OR p_error IS NULL OR NOT fugue_backup_execution.worker_admitted_v1() THEN
        RETURN false;
    END IF;
    UPDATE public.fugue_backup_artifacts a SET
        physical_delete_attempted_at=p_attempted,physical_delete_error=left(p_error,2048),
        physical_deleted_at=CASE WHEN p_error='' THEN p_attempted WHEN a.kind='longhorn-snapshot' THEN NULL ELSE a.physical_deleted_at END,
        manifest_json=CASE WHEN p_error='' AND a.kind='longhorn-snapshot' THEN jsonb_set(a.manifest_json::jsonb,'{metadata}',
            (CASE WHEN jsonb_typeof(a.manifest_json->'metadata')='object' THEN a.manifest_json::jsonb->'metadata' ELSE '{}'::jsonb END)
            || '{"longhorn_cleanup_version":"1"}'::jsonb) ELSE a.manifest_json::jsonb END
    WHERE a.id=p_id AND fugue_backup_execution.artifact_cleanup_eligible_v1(a);
    RETURN FOUND;
END
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_execution.record_run_cleanup_v1(p_id text,p_attempted timestamptz,p_error text)
RETURNS boolean
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
BEGIN
    IF p_attempted IS NULL OR p_error IS NULL OR NOT fugue_backup_execution.worker_admitted_v1() THEN
        RETURN false;
    END IF;
    UPDATE public.fugue_backup_runs r SET orphan_cleanup_attempted_at=p_attempted,
        orphan_cleanup_error=left(p_error,2048),orphan_cleanup_at=CASE WHEN p_error='' THEN p_attempted END
    WHERE r.id=p_id AND fugue_backup_execution.run_cleanup_eligible_v1(r);
    RETURN FOUND;
END
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_execution.longhorn_cleanup_references_v1(p_id text)
RETURNS boolean
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
    SELECT NOT EXISTS (SELECT FROM public.fugue_backup_artifacts a WHERE a.id=p_id AND a.kind='longhorn-snapshot'
        AND COALESCE(a.manifest_json->'metadata'->>'longhorn_backup_url','')<>''
        AND fugue_backup_execution.artifact_cleanup_eligible_v1(a))
    OR EXISTS (
        SELECT FROM public.fugue_backup_artifacts original JOIN public.fugue_backup_artifacts a
          ON a.kind='longhorn-snapshot' AND a.manifest_json->'metadata'->>'longhorn_backup_url'=original.manifest_json->'metadata'->>'longhorn_backup_url'
        WHERE original.id=p_id AND (
          (a.id<>p_id AND (a.protected OR a.status NOT IN ('deleted','expired')))
          OR EXISTS (SELECT FROM public.fugue_backup_restore_plans p WHERE p.artifact_id=a.id AND p.status NOT IN ('succeeded','failed','canceled') AND p.preview_json IS NULL)
          OR EXISTS (SELECT FROM public.fugue_backup_restore_runs r WHERE r.artifact_id=a.id AND r.status NOT IN ('succeeded','failed','canceled'))))
    WHERE fugue_backup_execution.owner_v1()='worker'
$function$;

REVOKE ALL ON FUNCTION fugue_backup_execution.artifact_cleanup_eligible_v1(public.fugue_backup_artifacts) FROM PUBLIC;
REVOKE ALL ON FUNCTION fugue_backup_execution.run_cleanup_eligible_v1(public.fugue_backup_runs) FROM PUBLIC;
REVOKE ALL ON FUNCTION fugue_backup_execution.cleanup_artifacts_v1(timestamptz,text,integer) FROM PUBLIC;
REVOKE ALL ON FUNCTION fugue_backup_execution.cleanup_runs_v1(timestamptz,integer) FROM PUBLIC;
REVOKE ALL ON FUNCTION fugue_backup_execution.cleanup_backend_v1(text,text) FROM PUBLIC;
REVOKE ALL ON FUNCTION fugue_backup_execution.record_artifact_cleanup_v1(text,timestamptz,text) FROM PUBLIC;
REVOKE ALL ON FUNCTION fugue_backup_execution.record_run_cleanup_v1(text,timestamptz,text) FROM PUBLIC;
REVOKE ALL ON FUNCTION fugue_backup_execution.longhorn_cleanup_references_v1(text) FROM PUBLIC;

GRANT EXECUTE ON FUNCTION
    fugue_backup_execution.cleanup_artifacts_v1(timestamptz,text,integer),
    fugue_backup_execution.cleanup_runs_v1(timestamptz,integer),
    fugue_backup_execution.cleanup_backend_v1(text,text),
    fugue_backup_execution.record_artifact_cleanup_v1(text,timestamptz,text),
    fugue_backup_execution.record_run_cleanup_v1(text,timestamptz,text),
    fugue_backup_execution.longhorn_cleanup_references_v1(text)
TO fugue_backup_execution_worker;
CREATE OR REPLACE FUNCTION fugue_backup_execution.record_scan_v1(p_pod_uid text)
RETURNS timestamptz
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
DECLARE scanned_at timestamptz;
BEGIN
    IF p_pod_uid IS NULL OR p_pod_uid !~ '^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$'
        OR NOT fugue_backup_execution.worker_admitted_v1() THEN
        RETURN NULL;
    END IF;
    INSERT INTO public.fugue_meta(key,value,updated_at)
    VALUES ('backup-execution/scan/v1',p_pod_uid,clock_timestamp())
    ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value,updated_at=clock_timestamp()
    RETURNING updated_at INTO scanned_at;
    RETURN scanned_at;
END
$function$;
REVOKE ALL ON FUNCTION fugue_backup_execution.record_scan_v1(text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION fugue_backup_execution.record_scan_v1(text) TO fugue_backup_execution_worker;
COMMIT;
