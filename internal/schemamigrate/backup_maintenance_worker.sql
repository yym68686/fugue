-- Install only the scoped queue capability. Ownership is transferred separately.
BEGIN;
SET LOCAL search_path = pg_catalog;
SET LOCAL lock_timeout = '250ms';

CREATE OR REPLACE FUNCTION fugue_backup_execution.maintenance_owner_v1()
RETURNS text
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
    SELECT COALESCE((SELECT value FROM public.fugue_meta WHERE key='backup-maintenance-writer/v1'),'api')
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_execution.maintenance_lock_held_v1(p_name text)
RETURNS boolean
LANGUAGE sql VOLATILE SET search_path = pg_catalog
AS $function$
    SELECT EXISTS (SELECT FROM pg_locks l CROSS JOIN (SELECT hashtextextended(p_name,0) AS lock_key) k
        WHERE l.locktype='advisory' AND l.pid=pg_backend_pid()
        AND l.objsubid=1 AND l.mode='ExclusiveLock' AND l.granted
        AND l.classid::bigint=((k.lock_key >> 32) & 4294967295)
        AND l.objid::bigint=(k.lock_key & 4294967295))
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_execution.maintenance_admitted_v1()
RETURNS boolean
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog
AS $function$
BEGIN
    -- A new connection cannot continue a pass whose session has been lost.
    IF NOT fugue_backup_execution.maintenance_lock_held_v1('backup-maintenance-writer/v1') THEN
        RETURN false;
    END IF;
    RETURN fugue_backup_execution.worker_admitted_v1()
        AND fugue_backup_execution.maintenance_owner_v1()='worker';
END
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_execution.maintenance_queue_v1()
RETURNS SETOF jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
BEGIN
    IF NOT fugue_backup_execution.maintenance_admitted_v1() THEN
        RETURN;
    END IF;
    RETURN QUERY SELECT j.body FROM public.fugue_storage_maintenance_jobs j
    WHERE j.kind IN ('retention','longhorn-reconcile','backup-cleanup')
       AND (j.status IN ('queued','running','retrying') OR (j.scope_id='' AND j.updated_at > statement_timestamp()-interval '15 minutes'))
    ORDER BY j.updated_at DESC,j.id DESC;
END
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_execution.maintenance_schedule_v1(p_id text,p_kind text)
RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
DECLARE
    moment timestamptz := clock_timestamp();
    job jsonb;
BEGIN
    IF p_id IS NULL OR p_id !~ '^storage_job_[0-9]{1,12}_[0-9a-f]{12}$' OR p_kind IS NULL OR p_kind NOT IN ('retention','longhorn-reconcile')
       OR NOT fugue_backup_execution.maintenance_admitted_v1() THEN
        RETURN NULL;
    END IF;
    INSERT INTO public.fugue_storage_maintenance_jobs AS j(id,kind,scope_id,status,updated_at,body)
    VALUES(p_id,p_kind,'','queued',moment,jsonb_build_object('id',p_id,'kind',p_kind,'execute',true,
           'status','queued','attempts',0,'created_at',moment,'updated_at',moment))
    ON CONFLICT DO NOTHING RETURNING j.body INTO job;
    RETURN job;
END
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_execution.maintenance_job_v1(p_id text)
RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
BEGIN
    IF NOT fugue_backup_execution.maintenance_admitted_v1() THEN
        RETURN NULL;
    END IF;
    RETURN (SELECT j.body FROM public.fugue_storage_maintenance_jobs j WHERE j.id=p_id
        AND j.kind IN ('retention','longhorn-reconcile','backup-cleanup'));
END
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_execution.maintenance_save_v1(p_id text,p_observed timestamptz,
    p_status text,p_attempts integer,p_retry_at timestamptz,p_error text,p_result jsonb)
RETURNS boolean
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
DECLARE
    moment timestamptz := clock_timestamp();
BEGIN
    IF p_status IS NULL OR p_attempts IS NULL OR p_attempts < 1 OR p_status NOT IN ('running','retrying','succeeded','failed')
       OR (p_result IS NOT NULL AND jsonb_typeof(p_result) <> 'object')
       OR ((p_status IN ('running','retrying')) <> (p_retry_at IS NOT NULL))
       OR NOT fugue_backup_execution.maintenance_admitted_v1() THEN
        RETURN false;
    END IF;
    UPDATE public.fugue_storage_maintenance_jobs j
    SET status=p_status,updated_at=greatest(moment,j.updated_at+interval '1 microsecond'),
        body=(j.body - 'error' - 'result' - 'retry_at') || jsonb_strip_nulls(jsonb_build_object(
            'status',p_status,'updated_at',greatest(moment,j.updated_at+interval '1 microsecond'),'attempts',p_attempts,
            'error',NULLIF(p_error,''),'retry_at',p_retry_at))
            || CASE WHEN p_result IS NULL THEN '{}'::jsonb ELSE jsonb_build_object('result',p_result) END
    WHERE j.id=p_id AND j.updated_at=p_observed AND j.kind IN ('retention','longhorn-reconcile','backup-cleanup')
      AND (p_status='running' AND j.status IN ('queued','retrying','running')
           AND COALESCE((j.body->>'retry_at')::timestamptz,'-infinity')<=moment
           AND p_retry_at>moment AND p_retry_at<=moment+interval '6 minutes'
           AND p_attempts=(j.body->>'attempts')::integer+1
           OR p_status<>'running' AND j.status='running' AND p_attempts=(j.body->>'attempts')::integer
           AND (j.body->>'retry_at')::timestamptz>moment
           AND (p_retry_at IS NULL OR p_retry_at<=moment+interval '6 minutes'));
    RETURN FOUND;
END
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_execution.maintenance_cleanup_count_v1(p_before timestamptz)
RETURNS integer
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
BEGIN
    IF p_before IS NULL OR NOT fugue_backup_execution.maintenance_admitted_v1() THEN
        RETURN NULL;
    END IF;
    RETURN (SELECT count(*)::integer FROM (
        SELECT FROM public.fugue_backup_artifacts a
        WHERE a.deleted_at<=p_before AND fugue_backup_execution.artifact_cleanup_eligible_v1(a)
        LIMIT 501
    ) candidates);
END
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_execution.maintenance_policies_v1(p_include_disabled boolean)
RETURNS SETOF public.fugue_backup_policies
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
BEGIN
    IF NOT fugue_backup_execution.maintenance_admitted_v1() THEN
        RETURN;
    END IF;
    RETURN QUERY SELECT p.* FROM public.fugue_backup_policies p
    WHERE p_include_disabled OR (p.enabled AND p.status<>'disabled')
    ORDER BY p.scope,p.name LIMIT 10001;
END
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_execution.maintenance_retention_eligible_v1(a public.fugue_backup_artifacts)
RETURNS boolean
LANGUAGE sql STABLE SET search_path = pg_catalog
AS $function$
    SELECT a.status='active' AND NOT a.protected
        AND NOT EXISTS (SELECT FROM public.fugue_backup_restore_plans p
            WHERE p.artifact_id=a.id AND p.status NOT IN ('succeeded','failed','canceled') AND p.preview_json IS NULL)
        AND NOT EXISTS (SELECT FROM public.fugue_backup_restore_runs r
            WHERE r.artifact_id=a.id AND r.status NOT IN ('succeeded','failed','canceled'))
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_execution.maintenance_retention_v1(
    p_policy text,p_slug text,p_execute boolean,p_enabled_only boolean)
RETURNS text[]
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
DECLARE
    policy public.fugue_backup_policies;
    keep_count integer;
    keep_latest integer;
    keep_days integer;
    moment timestamptz := clock_timestamp();
    ids text[];
    artifact_id text;
BEGIN
    IF p_execute IS NULL OR p_enabled_only IS NULL OR NOT fugue_backup_execution.maintenance_admitted_v1() THEN
        RETURN NULL;
    END IF;
    IF p_execute THEN
        SELECT p.* INTO policy FROM public.fugue_backup_policies p
        WHERE p.id=p_policy OR p.name=p_policy OR p.slug=p_slug LIMIT 1 FOR SHARE;
    ELSE
        SELECT p.* INTO policy FROM public.fugue_backup_policies p
        WHERE p.id=p_policy OR p.name=p_policy OR p.slug=p_slug LIMIT 1;
    END IF;
    IF NOT FOUND THEN
        RETURN NULL;
    END IF;
    IF p_enabled_only AND (NOT policy.enabled OR policy.status='disabled') THEN
        RETURN ARRAY[]::text[];
    END IF;
    -- Match model.NormalizeBackupPolicy and the legacy retention runner for
    -- rows created before those defaults were persisted.
    keep_count := policy.retain_count;
    IF keep_count <= 0 THEN
        keep_count := COALESCE((policy.retention_json->>'retain_count')::integer,0);
    END IF;
    IF keep_count <= 0 AND lower(btrim(COALESCE(policy.target_json->>'type','')))
        IN ('','control-plane-db','control-plane-postgres','platform-db','control-plane-database') THEN
        keep_count := 3;
    END IF;
    keep_latest := COALESCE((policy.retention_json->>'protect_latest')::integer,0);
    IF keep_latest <= 0 AND keep_count > 0 THEN
        keep_latest := keep_count;
    END IF;
    keep_days := COALESCE((policy.retention_json->>'retain_days')::integer,0);
    SELECT ARRAY(SELECT ranked.id FROM (
        SELECT a.id,a.created_at,row_number() OVER (ORDER BY a.created_at DESC,a.id DESC)-1 AS rank
        FROM public.fugue_backup_artifacts a
        WHERE a.policy_id=policy.id AND fugue_backup_execution.maintenance_retention_eligible_v1(a)
    ) ranked
    WHERE ranked.rank>=keep_latest AND ((keep_count>0 AND ranked.rank>=keep_count)
        OR (keep_days>0 AND ranked.created_at<moment-(keep_days*interval '24 hours')))
    ORDER BY ranked.rank) INTO ids;
    IF p_execute THEN
        FOREACH artifact_id IN ARRAY ids LOOP
            -- Restore creation takes this same lock. The second statement
            -- checks eligibility with a fresh snapshot after any wait.
            PERFORM FROM public.fugue_backup_artifacts a WHERE a.id=artifact_id FOR UPDATE;
            UPDATE public.fugue_backup_artifacts a SET status='expired',deleted_at=moment
            WHERE a.id=artifact_id AND fugue_backup_execution.maintenance_retention_eligible_v1(a);
        END LOOP;
    END IF;
    RETURN ids;
END
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_execution.maintenance_longhorn_reference_v1(p_kind text,p_ref text)
RETURNS boolean
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
BEGIN
    IF COALESCE(p_ref,'')='' OR NOT fugue_backup_execution.maintenance_admitted_v1() THEN
        RETURN NULL;
    END IF;
    IF p_kind='run' THEN
        RETURN EXISTS (SELECT FROM public.fugue_backup_artifacts a WHERE a.run_id=p_ref);
    ELSIF p_kind='url' THEN
        RETURN EXISTS (SELECT FROM public.fugue_backup_artifacts a
            WHERE a.kind='longhorn-snapshot' AND a.manifest_json->'metadata'->>'longhorn_backup_url'=p_ref);
    END IF;
    RETURN NULL;
END
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_execution.maintenance_longhorn_candidate_v1(r public.fugue_backup_runs,p_observed timestamptz)
RETURNS boolean
LANGUAGE sql STABLE SET search_path = pg_catalog
AS $function$
    SELECT r.updated_at=p_observed AND r.status IN ('failed','canceled')
        AND (r.locked_until IS NULL OR r.locked_until<=statement_timestamp())
        AND COALESCE(r.finished_at,r.updated_at)<=statement_timestamp()-interval '30 minutes'
        AND lower(btrim(r.target_json->>'engine'))='longhorn-snapshot'
        AND (r.target_type IN ('control-plane-db','app-database') OR
            (r.target_type='persistent-storage' AND r.target_json->>'protection_requirement'='online_snapshot'
            AND length(r.target_json->>'source_revision')=64 AND length(r.target_json->>'source_id')=64
            AND r.app_id IS NOT NULL AND r.tenant_id IS NOT NULL AND r.project_id IS NOT NULL))
        AND NOT EXISTS (SELECT FROM public.fugue_backup_artifacts a WHERE a.run_id=r.id)
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_execution.maintenance_longhorn_backend_v1(p_run text,p_observed timestamptz)
RETURNS TABLE(backend jsonb,secret_id text,credential_revision text,sealed_credential text,needs_envelope boolean)
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
BEGIN
    IF NOT fugue_backup_execution.maintenance_admitted_v1() THEN
        RETURN;
    END IF;
    RETURN QUERY SELECT to_jsonb(b) - 'credentials_json' - 'credential_secret_id' - 'capabilities_json' ||
        jsonb_build_object('capabilities',b.capabilities_json,'credentials',
            jsonb_strip_nulls(jsonb_build_object('access_key_id',b.credentials_json->>'access_key_id'))),
        c.id,encode(sha256(convert_to(c.ciphertext,'UTF8')),'hex'),
        CASE WHEN c.tenant_id IS NOT DISTINCT FROM b.tenant_id
                  AND (b.credential_secret_id='' OR c.id=b.credential_secret_id)
                  AND c.worker_source_sha256=encode(sha256(convert_to(c.ciphertext,'UTF8')),'hex')
             THEN NULLIF(c.worker_ciphertext,'') END,
        c.id IS NOT NULL OR COALESCE(b.credential_secret_id,'')<>''
          OR COALESCE(b.credentials_json->>'secret_access_key','')<>'' OR COALESCE(b.credentials_json->>'token','')<>''
    FROM public.fugue_backup_runs r
    JOIN public.fugue_backup_backends b ON b.id=r.backend_id
    LEFT JOIN public.fugue_backup_backend_secrets c ON c.backend_id=b.id
    WHERE r.id=p_run AND fugue_backup_execution.maintenance_longhorn_candidate_v1(r,p_observed)
        AND (b.tenant_id IS NULL OR b.tenant_id=COALESCE(r.tenant_id,r.target_tenant_id)
             OR (r.tenant_id IS NULL AND r.target_tenant_id IS NULL AND r.target_type='control-plane-db'));
END
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_execution.maintenance_longhorn_recover_v1(p_observed timestamptz,p_status text,p_artifact jsonb)
RETURNS SETOF public.fugue_backup_artifacts
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
DECLARE
    source public.fugue_backup_runs;
    artifact public.fugue_backup_artifacts;
    target jsonb := p_artifact->'target';
    manifest jsonb := p_artifact->'manifest';
    backup_url text := manifest->'metadata'->>'longhorn_backup_url';
BEGIN
    IF NOT fugue_backup_execution.maintenance_admitted_v1()
       OR NOT fugue_backup_execution.maintenance_lock_held_v1('fugue-backup-orphan-manifest-cleanup-v1')
       OR NOT fugue_backup_execution.maintenance_lock_held_v1('fugue-backup-failed-run-object-gc-v1')
       OR COALESCE(backup_url,'')='' OR p_artifact->>'kind' IS DISTINCT FROM 'longhorn-snapshot'
       OR p_artifact->>'status' IS DISTINCT FROM 'active'
       OR (manifest->'metadata'->>'repository_verification' IS DISTINCT FROM 'referenced_objects_present'
           AND (target->>'type' IS DISTINCT FROM 'persistent-storage' OR manifest->'metadata'->>'repository_verification' IS DISTINCT FROM 'config_verified'))
       OR manifest->>'artifact_id' IS DISTINCT FROM p_artifact->>'id'
       OR manifest->>'run_id' IS DISTINCT FROM p_artifact->>'run_id'
       OR manifest->'target' IS DISTINCT FROM target
       OR COALESCE((p_artifact->>'size_bytes')::bigint,0)<0 OR COALESCE((p_artifact->>'logical_bytes')::bigint,0)<=0 THEN
        RETURN;
    END IF;
    SELECT r.* INTO source FROM public.fugue_backup_runs r WHERE r.id=p_artifact->>'run_id' FOR UPDATE;
    IF NOT FOUND OR NOT COALESCE(fugue_backup_execution.maintenance_longhorn_candidate_v1(source,p_observed),false)
       OR source.status IS DISTINCT FROM p_status
       OR (p_artifact->>'backend_id') IS DISTINCT FROM source.backend_id
       OR (p_artifact->>'policy_id') IS DISTINCT FROM source.policy_id
       OR (target->>'type') IS DISTINCT FROM source.target_type
       OR (target->>'engine') IS DISTINCT FROM 'longhorn-snapshot'
       OR (source.target_type='persistent-storage' AND (
            target->>'source_revision' IS DISTINCT FROM source.target_json->>'source_revision'
            OR target->>'source_id' IS DISTINCT FROM source.target_json->>'source_id'
            OR manifest->'metadata'->>'manifest_version' IS DISTINCT FROM '2'
            OR COALESCE(length(manifest->'metadata'->>'config_sha256'),0)<>64
            OR p_artifact->>'manifest_object_key' IS DISTINCT FROM concat_ws('/','apps',source.tenant_id,source.project_id,source.app_id,source.id,'persistent-storage','manifest.json')))
       OR source.artifact_count<>0 OR source.bytes_written<>0 OR source.logical_bytes<>0
       OR (p_artifact->>'tenant_id') IS DISTINCT FROM (CASE WHEN source.target_type IN ('app-database','persistent-storage') THEN source.tenant_id END)
       OR (p_artifact->>'project_id') IS DISTINCT FROM (CASE WHEN source.target_type IN ('app-database','persistent-storage') THEN source.project_id END)
       OR (p_artifact->>'app_id') IS DISTINCT FROM (CASE WHEN source.target_type IN ('app-database','persistent-storage') THEN source.app_id END)
       OR (target->>'tenant_id') IS DISTINCT FROM (CASE WHEN source.target_type IN ('app-database','persistent-storage') THEN NULLIF(source.target_json->>'tenant_id','') END)
       OR (target->>'project_id') IS DISTINCT FROM (CASE WHEN source.target_type IN ('app-database','persistent-storage') THEN NULLIF(source.target_json->>'project_id','') END)
       OR (target->>'app_id') IS DISTINCT FROM (CASE WHEN source.target_type IN ('app-database','persistent-storage') THEN NULLIF(source.target_json->>'app_id','') END)
       OR EXISTS (SELECT FROM public.fugue_backup_artifacts a WHERE a.kind='longhorn-snapshot'
            AND a.manifest_json->'metadata'->>'longhorn_backup_url'=backup_url) THEN
        RETURN;
    END IF;
    INSERT INTO public.fugue_backup_artifacts AS a (id,run_id,policy_id,tenant_id,project_id,app_id,target_type,
        target_tenant_id,target_project_id,target_app_id,target_json,backend_id,kind,version,object_key,manifest_object_key,
        sha256,size_bytes,logical_bytes,status,protected,billable,billing_class,manifest_digest,manifest_json,created_at)
    VALUES (p_artifact->>'id',source.id,source.policy_id,p_artifact->>'tenant_id',p_artifact->>'project_id',p_artifact->>'app_id',source.target_type,
        target->>'tenant_id',target->>'project_id',target->>'app_id',target,source.backend_id,'longhorn-snapshot',COALESCE(p_artifact->>'version',''),
        COALESCE(p_artifact->>'object_key',''),COALESCE(p_artifact->>'manifest_object_key',''),COALESCE(p_artifact->>'sha256',''),
        COALESCE((p_artifact->>'size_bytes')::bigint,0),(p_artifact->>'logical_bytes')::bigint,'active',(p_artifact->>'protected')::boolean,
        (p_artifact->>'billable')::boolean,COALESCE(p_artifact->>'billing_class',''),p_artifact->>'manifest_digest',manifest,
        (p_artifact->>'created_at')::timestamptz)
    ON CONFLICT (id) DO NOTHING RETURNING a.* INTO artifact;
    IF NOT FOUND THEN
        RETURN;
    END IF;
    UPDATE public.fugue_backup_runs r SET artifact_count=1,bytes_written=artifact.size_bytes,
        logical_bytes=artifact.logical_bytes,updated_at=clock_timestamp() WHERE r.id=source.id;
    RETURN NEXT artifact;
END
$function$;

REVOKE ALL ON FUNCTION fugue_backup_execution.maintenance_owner_v1(),
    fugue_backup_execution.maintenance_lock_held_v1(text),fugue_backup_execution.maintenance_admitted_v1(), fugue_backup_execution.maintenance_queue_v1(),
    fugue_backup_execution.maintenance_schedule_v1(text,text), fugue_backup_execution.maintenance_job_v1(text),
    fugue_backup_execution.maintenance_save_v1(text,timestamptz,text,integer,timestamptz,text,jsonb),
    fugue_backup_execution.maintenance_cleanup_count_v1(timestamptz),fugue_backup_execution.maintenance_policies_v1(boolean),
    fugue_backup_execution.maintenance_retention_eligible_v1(public.fugue_backup_artifacts),
    fugue_backup_execution.maintenance_retention_v1(text,text,boolean,boolean),
    fugue_backup_execution.maintenance_longhorn_reference_v1(text,text),
    fugue_backup_execution.maintenance_longhorn_candidate_v1(public.fugue_backup_runs,timestamptz),
    fugue_backup_execution.maintenance_longhorn_backend_v1(text,timestamptz),
    fugue_backup_execution.maintenance_longhorn_recover_v1(timestamptz,text,jsonb) FROM PUBLIC;

GRANT EXECUTE ON FUNCTION fugue_backup_execution.maintenance_owner_v1(), fugue_backup_execution.maintenance_queue_v1(),
    fugue_backup_execution.maintenance_schedule_v1(text,text), fugue_backup_execution.maintenance_job_v1(text),
    fugue_backup_execution.maintenance_save_v1(text,timestamptz,text,integer,timestamptz,text,jsonb),
    fugue_backup_execution.maintenance_cleanup_count_v1(timestamptz),fugue_backup_execution.maintenance_policies_v1(boolean),
    fugue_backup_execution.maintenance_retention_v1(text,text,boolean,boolean),
    fugue_backup_execution.maintenance_longhorn_reference_v1(text,text),
    fugue_backup_execution.maintenance_longhorn_backend_v1(text,timestamptz),
    fugue_backup_execution.maintenance_longhorn_recover_v1(timestamptz,text,jsonb) TO fugue_backup_execution_worker;
COMMIT;
