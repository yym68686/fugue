-- The backup executor's database login may resolve a storage credential only
-- for its own unexpired durable claim. The default owner remains the API.
BEGIN;
SET LOCAL search_path = pg_catalog;
SET LOCAL lock_timeout = '250ms';

CREATE SCHEMA IF NOT EXISTS fugue_backup_execution;
REVOKE ALL ON SCHEMA fugue_backup_execution FROM PUBLIC;

CREATE OR REPLACE FUNCTION fugue_backup_execution.owner_v1()
RETURNS text
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
    SELECT COALESCE((SELECT value FROM public.fugue_meta WHERE key='backup-execution/owner/v1'), 'api')
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_execution.run_v1(p_run_id text)
RETURNS SETOF public.fugue_backup_runs
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
    SELECT r.* FROM public.fugue_backup_runs r
    WHERE r.id=p_run_id AND fugue_backup_execution.owner_v1()='worker'
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_execution.worker_admitted_v1()
RETURNS boolean
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog
AS $function$
BEGIN
    IF NOT pg_try_advisory_xact_lock_shared(hashtextextended('backup-execution/owner/v1',0)) THEN
        RETURN false;
    END IF;
    RETURN fugue_backup_execution.owner_v1()='worker';
END
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_execution.pending_v1(p_lane text, p_limit integer)
RETURNS SETOF public.fugue_backup_runs
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
    SELECT r.* FROM public.fugue_backup_runs r
    WHERE fugue_backup_execution.owner_v1()='worker' AND r.status='pending'
      AND (r.next_retry_at IS NULL OR r.next_retry_at<=statement_timestamp())
      AND CASE p_lane
          WHEN 'ordinary' THEN r.trigger<>'retry' AND r.lease_owner='' AND r.locked_until IS NULL AND r.started_at IS NULL
              AND r.target_type<>'control-plane-db' AND r.target_json->>'engine' IS DISTINCT FROM 'longhorn-snapshot'
          WHEN 'coordinated' THEN r.trigger<>'retry'
              AND (r.target_type='control-plane-db' OR r.target_json->>'engine'='longhorn-snapshot')
          WHEN 'retry' THEN r.trigger='retry' AND r.next_retry_at IS NOT NULL
          ELSE false
      END
    ORDER BY CASE WHEN p_lane='retry' THEN r.next_retry_at END, r.created_at,r.id
    LIMIT greatest(0,least(COALESCE(p_limit,0),500))
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_execution.policy_v1(p_id text)
RETURNS SETOF public.fugue_backup_policies
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
    SELECT p.* FROM public.fugue_backup_policies p
    WHERE p.id=p_id AND fugue_backup_execution.owner_v1()='worker'
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_execution.policies_v1(p_lane text,p_limit integer)
RETURNS SETOF public.fugue_backup_policies
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
    SELECT p.* FROM public.fugue_backup_policies p
    WHERE fugue_backup_execution.owner_v1()='worker' AND p.enabled AND p.status='active'
      AND CASE p_lane
          WHEN 'needs-schedule' THEN p.next_run_at IS NULL
          WHEN 'due' THEN p.next_run_at<=statement_timestamp()
          ELSE false
      END
    ORDER BY CASE WHEN p_lane='due' THEN p.next_run_at ELSE p.created_at END,p.id
    LIMIT greatest(0,least(COALESCE(p_limit,0),500))
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_execution.repair_schedule_v1(p_policy text,p_schedule text,p_status text,p_reason text,
    p_next timestamptz,p_old_schedule text,p_old_next timestamptz,p_old_last timestamptz)
RETURNS boolean
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
BEGIN
    IF p_status NOT IN ('active','error') OR (p_status='active' AND p_next IS NULL) OR
       NOT fugue_backup_execution.worker_admitted_v1() THEN
        RETURN false;
    END IF;
    UPDATE public.fugue_backup_policies p SET schedule=p_schedule,status=p_status,disabled_reason=p_reason,
        next_run_at=p_next,updated_at=clock_timestamp()
    WHERE p.id=p_policy AND p.enabled AND p.status='active' AND p.schedule=p_old_schedule
      AND p.next_run_at IS NOT DISTINCT FROM p_old_next AND p.last_run_at IS NOT DISTINCT FROM p_old_last;
    RETURN FOUND;
END
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_execution.retryable_v1(p_run public.fugue_backup_runs)
RETURNS boolean
LANGUAGE sql IMMUTABLE SET search_path = pg_catalog
AS $function$
    SELECT p_run.status='failed' AND p_run.trigger<>'manual' AND p_run.finished_at IS NOT NULL
      AND p_run.error_code NOT IN ('backup_policy_disabled','managed_postgres_suspended')
      AND p_run.retry_count < CASE
          WHEN p_run.target_json->>'engine'='longhorn-snapshot'
            AND lower(p_run.error_message) LIKE '%failed to acquire lock%'
            AND lower(p_run.error_message) LIKE '%backup create/restore%' THEN 24
          ELSE 3
      END
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_execution.retries_to_publish_v1(p_limit integer)
RETURNS SETOF public.fugue_backup_runs
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
    SELECT r.* FROM public.fugue_backup_policies p
    JOIN public.fugue_backup_runs r ON r.id=p.last_run_id AND r.policy_id=p.id
    WHERE fugue_backup_execution.owner_v1()='worker' AND p.enabled AND p.status='active'
      AND fugue_backup_execution.retryable_v1(r)
      AND r.target_json->>'policy_revision' IS NOT DISTINCT FROM p.target_json->>'policy_revision'
    ORDER BY r.finished_at,r.id
    LIMIT greatest(0,least(COALESCE(p_limit,0),500))
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_execution.enqueue_v1(p_run text,p_policy text,p_retry_of text,p_trigger text,
    p_target jsonb,p_schedule text,p_updated timestamptz,p_next timestamptz,p_retry_at timestamptz)
RETURNS SETOF public.fugue_backup_runs
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
DECLARE
    policy public.fugue_backup_policies;
    failed public.fugue_backup_runs;
    queued public.fugue_backup_runs;
    target jsonb;
    now_at timestamptz;
    attempts integer := 1;
    retries integer := 0;
    backend text;
    queued_version text;
    actor text := 'backup-scheduler';
BEGIN
    IF COALESCE(p_run,'')='' OR p_trigger IS NULL OR p_trigger NOT IN ('scheduled','retry') OR
       NOT fugue_backup_execution.worker_admitted_v1() THEN
        RETURN;
    END IF;
    -- Workspace retirement and artifact/snapshot creation use this same lock.
    IF p_target->>'type'='data-workspace' AND NOT pg_try_advisory_xact_lock(hashtextextended('fugue-data-references-v1',0)) THEN
        RETURN;
    END IF;
    SELECT p.* INTO policy FROM public.fugue_backup_policies p WHERE p.id=p_policy FOR UPDATE;
    now_at := clock_timestamp();
    IF NOT FOUND OR NOT policy.enabled OR policy.status<>'active' OR policy.schedule IS DISTINCT FROM p_schedule OR
       policy.updated_at IS DISTINCT FROM p_updated OR p_next IS NULL OR p_next<=now_at THEN
        RETURN;
    END IF;
    IF policy.target_json->>'policy_revision' IS DISTINCT FROM p_target->>'policy_revision' THEN
        RETURN;
    END IF;
    backend := policy.backend_id;
    queued_version := policy.version;
    IF p_trigger='scheduled' THEN
        IF policy.next_run_at IS NULL OR policy.next_run_at>now_at THEN
            RETURN;
        END IF;
    ELSE
        SELECT f.* INTO failed FROM public.fugue_backup_runs f
        WHERE f.id=p_retry_of AND f.id=policy.last_run_id AND f.policy_id=policy.id AND fugue_backup_execution.retryable_v1(f);
        IF NOT FOUND OR p_retry_at IS NULL OR
           failed.target_json->>'policy_revision' IS DISTINCT FROM policy.target_json->>'policy_revision' THEN
            RETURN;
        END IF;
        attempts := failed.attempt+1;
        retries := failed.retry_count+1;
        backend := COALESCE(failed.backend_id,backend);
        queued_version := COALESCE(NULLIF(failed.version,''),queued_version);
        actor := 'backup-retry';
    END IF;
    IF policy.target_type='data-workspace' AND (
        p_target->>'type' IS DISTINCT FROM policy.target_type OR EXISTS (
            SELECT 1 FROM public.fugue_storage_maintenance_jobs j WHERE j.kind='workspace-retire' AND j.body->>'execute'='true'
              AND j.scope_id IN (policy.target_json->>'workspace_id',policy.target_json->>'name')
        )) THEN
        RETURN;
    END IF;
    target := policy.target_json;
    -- Application identity came from the policy. Only its current placement
    -- may be proposed by the worker as it admits the scheduled run.
    IF policy.target_type='app-database' AND p_target->>'type'='app-database'
       AND COALESCE(p_target->>'runtime_id','')<>''
       AND (p_target->>'tenant_id') IS NOT DISTINCT FROM COALESCE(policy.target_tenant_id,policy.tenant_id)
       AND (p_target->>'project_id') IS NOT DISTINCT FROM COALESCE(policy.target_project_id,policy.project_id)
       AND (p_target->>'app_id') IS NOT DISTINCT FROM COALESCE(policy.target_app_id,policy.app_id) THEN
        target := target || jsonb_strip_nulls(jsonb_build_object('runtime_id',p_target->'runtime_id','service_name',p_target->'service_name','database',p_target->'database',
            'tenant_id',p_target->'tenant_id','project_id',p_target->'project_id','app_id',p_target->'app_id','name',p_target->'name'));
    END IF;
    IF policy.target_type='app-database' THEN
        PERFORM id FROM public.fugue_apps WHERE id=COALESCE(policy.app_id,target->>'app_id') FOR UPDATE;
        IF NOT FOUND OR EXISTS (
            SELECT 1 FROM public.fugue_operations o JOIN public.fugue_backing_services s ON s.id=o.service_id
            WHERE o.app_id=COALESCE(policy.app_id,target->>'app_id')
              AND o.type IN ('database-suspend','database-resume','database-resize','database-image-migrate')
              AND o.status IN ('pending','running','waiting-agent')
              AND (COALESCE(target->>'service_name','')='' OR s.name=target->>'service_name' OR s.spec_json->'postgres'->>'service_name'=target->>'service_name')
        ) THEN
            RETURN;
        END IF;
    END IF;
    INSERT INTO public.fugue_backup_runs AS r (id,policy_id,tenant_id,project_id,app_id,target_type,target_tenant_id,target_project_id,
        target_app_id,target_json,backend_id,trigger,version,status,attempt,retry_count,requested_by_type,requested_by_id,
        next_retry_at,created_at,updated_at,error_code,error_message)
    VALUES (p_run,policy.id,policy.tenant_id,policy.project_id,policy.app_id,policy.target_type,target->>'tenant_id',target->>'project_id',
        target->>'app_id',target,backend,p_trigger,queued_version,CASE WHEN backend IS NULL THEN 'blocked' ELSE 'pending' END,
        attempts,retries,'system',actor,p_retry_at,now_at,now_at,CASE WHEN backend IS NULL THEN 'backup_backend_missing' ELSE '' END,
        CASE WHEN backend IS NULL THEN 'backup backend is not configured' ELSE '' END)
    ON CONFLICT DO NOTHING RETURNING r.* INTO queued;
    IF NOT FOUND THEN
        RETURN;
    END IF;
    UPDATE public.fugue_backup_policies SET target_json=target,target_tenant_id=target->>'tenant_id',target_project_id=target->>'project_id',
        target_app_id=target->>'app_id',last_run_id=queued.id,last_run_at=now_at,next_run_at=p_next,updated_at=now_at WHERE id=policy.id;
    RETURN NEXT queued;
END
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_execution.expired_v1(p_limit integer)
RETURNS SETOF public.fugue_backup_runs
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
    SELECT r.* FROM public.fugue_backup_runs r
    WHERE fugue_backup_execution.owner_v1()='worker' AND r.status='running'
      AND COALESCE(r.locked_until,COALESCE(r.heartbeat_at,r.updated_at)+INTERVAL '2 minutes')<statement_timestamp()
    ORDER BY COALESCE(r.locked_until,COALESCE(r.heartbeat_at,r.updated_at)+INTERVAL '2 minutes'),r.created_at,r.id
    LIMIT greatest(0,least(COALESCE(p_limit,0),500))
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_execution.recover_v1(p_run_id text, p_attempt text,
    p_updated timestamptz, p_expires timestamptz, p_heartbeat timestamptz, p_retry timestamptz)
RETURNS SETOF public.fugue_backup_runs
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
DECLARE
    recovered_at timestamptz;
BEGIN
    IF NOT fugue_backup_execution.worker_admitted_v1() THEN
        RETURN;
    END IF;
    IF NOT pg_try_advisory_xact_lock(hashtextextended('backup-execution/attempt/' || p_run_id,0)) THEN
        RETURN;
    END IF;
    recovered_at := clock_timestamp();
    RETURN QUERY UPDATE public.fugue_backup_runs r
      SET status=CASE WHEN r.target_json->>'engine'='longhorn-snapshot' THEN 'pending' ELSE 'failed' END,
          lease_owner=CASE WHEN r.target_json->>'engine'='longhorn-snapshot' THEN '' ELSE r.lease_owner END,
          locked_until=NULL, heartbeat_at=recovered_at, updated_at=recovered_at,
          error_code=CASE WHEN r.target_json->>'engine'='longhorn-snapshot' THEN '' ELSE 'backup_run_lost' END,
          error_message=CASE WHEN r.target_json->>'engine'='longhorn-snapshot' THEN ''
              ELSE 'backup run lease expired before completion; worker likely restarted or lost ownership' END,
          next_retry_at=CASE WHEN r.target_json->>'engine'='longhorn-snapshot' THEN recovered_at ELSE r.next_retry_at END,
          finished_at=CASE WHEN r.target_json->>'engine'='longhorn-snapshot' THEN NULL ELSE recovered_at END
      WHERE r.id=p_run_id AND r.status='running' AND r.lease_owner=p_attempt AND r.updated_at=p_updated
        AND r.locked_until IS NOT DISTINCT FROM p_expires AND r.heartbeat_at IS NOT DISTINCT FROM p_heartbeat
        AND r.next_retry_at IS NOT DISTINCT FROM p_retry
        AND COALESCE(r.locked_until,COALESCE(r.heartbeat_at,r.updated_at)+INTERVAL '2 minutes')<recovered_at
      RETURNING r.*;
END
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_execution.claim_v1(p_run_id text, p_attempt text)
RETURNS SETOF public.fugue_backup_runs
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
DECLARE
    candidate public.fugue_backup_runs;
    target_app text;
    service_name text;
    mutation text;
    failure_code text;
    failure_message text;
    claimed_at timestamptz;
BEGIN
    IF COALESCE(p_attempt,'')='' OR NOT fugue_backup_execution.worker_admitted_v1() THEN
        RETURN;
    END IF;
    SELECT r.* INTO candidate FROM public.fugue_backup_runs r WHERE r.id=p_run_id AND r.status='pending';
    IF NOT FOUND THEN
        RETURN;
    END IF;
    IF candidate.target_type='app-database' THEN
        target_app := COALESCE(NULLIF(candidate.app_id,''),NULLIF(candidate.target_app_id,''),
            NULLIF(candidate.target_json->>'app_id',''));
        IF target_app IS NULL OR COALESCE(NULLIF(candidate.target_json->>'app_id',''),target_app)<>target_app THEN
            RETURN;
        END IF;
        -- Application database lifecycle admission locks the same app row
        -- before checking active backup runs. Keep that order here as well.
        PERFORM id FROM public.fugue_apps WHERE id=target_app FOR UPDATE;
        IF NOT FOUND THEN
            RETURN;
        END IF;
        service_name := COALESCE(candidate.target_json->>'service_name','');
        SELECT o.type INTO mutation
        FROM public.fugue_operations o JOIN public.fugue_backing_services s ON s.id=o.service_id
        WHERE o.app_id=target_app AND o.type IN ('database-suspend','database-resume','database-resize','database-image-migrate')
          AND o.status IN ('pending','running','waiting-agent')
          AND (service_name='' OR s.name=service_name OR s.spec_json->'postgres'->>'service_name'=service_name)
        ORDER BY CASE o.type WHEN 'database-suspend' THEN 0 WHEN 'database-resume' THEN 1 ELSE 2 END, o.created_at,o.id
        LIMIT 1;
        IF mutation IN ('database-suspend','database-resume','database-resize') THEN
            failure_code := 'managed_postgres_' || substr(mutation,10) || '_in_progress';
            failure_message := failure_code || ': wait for ' || replace(mutation,'-',' ') || ' to finish before starting backup';
        ELSIF mutation IS NOT NULL THEN
            failure_code := 'managed_postgres_mutation_in_progress';
            failure_message := failure_code || ': wait for the active database mutation to finish before starting backup';
        END IF;
    END IF;
    claimed_at := clock_timestamp();
    IF failure_code IS NOT NULL THEN
        RETURN QUERY UPDATE public.fugue_backup_runs r
          SET status='failed', lease_owner='', locked_until=NULL, heartbeat_at=NULL,
              error_code=failure_code, error_message=failure_message, updated_at=claimed_at, finished_at=claimed_at
          WHERE r.id=p_run_id AND r.status='pending' AND (r.next_retry_at IS NULL OR r.next_retry_at<=claimed_at)
          RETURNING r.*;
        RETURN;
    END IF;
    RETURN QUERY UPDATE public.fugue_backup_runs r
      SET status='running', lease_owner=p_attempt, locked_until=claimed_at+INTERVAL '2 minutes',
          heartbeat_at=claimed_at, updated_at=claimed_at, started_at=claimed_at
      WHERE r.id=p_run_id AND r.status='pending' AND (r.next_retry_at IS NULL OR r.next_retry_at<=claimed_at)
      RETURNING r.*;
END
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_execution.heartbeat_v1(p_run_id text, p_attempt text)
RETURNS TABLE(heartbeat_at timestamptz, locked_until timestamptz)
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
DECLARE
    observed_at timestamptz;
BEGIN
    IF COALESCE(p_attempt,'')='' OR NOT fugue_backup_execution.worker_admitted_v1() THEN
        RETURN;
    END IF;
    observed_at := clock_timestamp();
    RETURN QUERY
      UPDATE public.fugue_backup_runs r
      SET locked_until=observed_at+INTERVAL '2 minutes', heartbeat_at=observed_at, updated_at=observed_at
      WHERE r.id=p_run_id AND r.status='running' AND r.lease_owner=p_attempt AND r.locked_until>=clock_timestamp()
      RETURNING r.heartbeat_at,r.locked_until;
END
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_execution.claim_backend_v1(p_run_id text, p_attempt text)
RETURNS TABLE(backend jsonb, secret_id text, credential_revision text, sealed_credential text, needs_envelope boolean)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
    SELECT to_jsonb(b) - 'credentials_json' - 'credential_secret_id' - 'capabilities_json' ||
        jsonb_build_object('capabilities', b.capabilities_json, 'credentials',
            jsonb_strip_nulls(jsonb_build_object('access_key_id', b.credentials_json->>'access_key_id'))),
        c.id,
        encode(sha256(convert_to(c.ciphertext,'UTF8')),'hex'),
        CASE WHEN c.tenant_id IS NOT DISTINCT FROM b.tenant_id
                  AND (b.credential_secret_id='' OR c.id=b.credential_secret_id)
                  AND c.worker_source_sha256=encode(sha256(convert_to(c.ciphertext,'UTF8')),'hex')
             THEN NULLIF(c.worker_ciphertext,'') END,
        c.id IS NOT NULL OR COALESCE(b.credential_secret_id,'')<>''
          OR COALESCE(b.credentials_json->>'secret_access_key','')<>'' OR COALESCE(b.credentials_json->>'token','')<>''
    FROM public.fugue_backup_runs r
    JOIN public.fugue_backup_backends b ON b.id=r.backend_id
    LEFT JOIN public.fugue_backup_backend_secrets c ON c.backend_id=b.id
    WHERE fugue_backup_execution.owner_v1()='worker'
      AND p_attempt<>'' AND r.id=p_run_id AND r.lease_owner=p_attempt
      AND r.status='running' AND r.locked_until>statement_timestamp()
      AND (b.tenant_id IS NULL OR b.tenant_id=COALESCE(r.tenant_id,r.target_tenant_id) OR
           r.target_type IN ('control-plane-db','registry','platform-component'))
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_execution.postgres_metadata_v1(p_spec jsonb)
RETURNS jsonb
LANGUAGE sql IMMUTABLE SET search_path = pg_catalog
AS $function$
    SELECT CASE WHEN jsonb_typeof(p_spec)='object' THEN jsonb_strip_nulls(jsonb_build_object(
        'runtime_id',p_spec->'runtime_id','service_name',p_spec->'service_name',
        'database',p_spec->'database','user',p_spec->'user','suspended',p_spec->'suspended')) END
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_execution.backend_scope_v1(p_id text,p_tenant_id text)
RETURNS TABLE(id text,tenant_id text)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
    SELECT b.id,COALESCE(b.tenant_id,'') FROM public.fugue_backup_backends b
    WHERE b.id=p_id AND (b.tenant_id IS NULL OR b.tenant_id=p_tenant_id)
      AND fugue_backup_execution.owner_v1()='worker'
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_execution.project_scope_v1(p_id text)
RETURNS TABLE(id text,tenant_id text)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
    SELECT p.id,COALESCE(p.tenant_id,'') FROM public.fugue_projects p
    WHERE p.id=p_id AND fugue_backup_execution.owner_v1()='worker'
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_execution.runtime_scope_v1(p_id text,p_tenant_id text)
RETURNS TABLE(id text,visible boolean)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
    SELECT r.id,r.type='managed-shared' OR trim(r.access_mode) IN ('platform-shared','public') OR
        (p_tenant_id<>'' AND (COALESCE(r.tenant_id,'')=p_tenant_id OR EXISTS (
            SELECT 1 FROM public.fugue_runtime_access_grants g WHERE g.runtime_id=r.id AND g.tenant_id=p_tenant_id)))
    FROM public.fugue_runtimes r WHERE r.id=p_id AND fugue_backup_execution.owner_v1()='worker'
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_execution.workspace_scope_v1(p_id_or_name text,p_slug text,p_tenant_id text)
RETURNS TABLE(id text,tenant_id text,project_id text,name text,storage_backend_id text)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
    SELECT w.id,COALESCE(w.tenant_id,''),COALESCE(w.project_id,''),w.name,COALESCE(w.storage_backend_id,'')
    FROM public.fugue_data_workspaces w
    WHERE (w.id=p_id_or_name OR w.name=p_id_or_name OR w.slug=p_slug)
      AND (p_tenant_id IS NULL OR w.tenant_id=p_tenant_id) AND fugue_backup_execution.owner_v1()='worker'
      AND EXISTS (
          SELECT 1 FROM public.fugue_backup_runs r
          WHERE r.status='running' AND r.locked_until>statement_timestamp() AND r.target_type='data-workspace'
            AND COALESCE(r.tenant_id,r.target_tenant_id,w.tenant_id) IS NOT DISTINCT FROM w.tenant_id
            AND COALESCE(r.project_id,r.target_project_id,w.project_id) IS NOT DISTINCT FROM w.project_id
            AND COALESCE(NULLIF(r.target_json->>'workspace_id',''),r.target_json->>'name') IN (w.id,w.name,w.slug)
      )
    ORDER BY (w.id=p_id_or_name) DESC,w.id LIMIT 1
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_execution.claim_workspace_v1(p_run text,p_attempt text,p_workspace text)
RETURNS SETOF public.fugue_data_workspaces
LANGUAGE sql STABLE SET search_path = pg_catalog
AS $function$
    SELECT w.* FROM public.fugue_backup_runs r JOIN public.fugue_data_workspaces w ON w.id=p_workspace
    WHERE r.id=p_run AND p_attempt<>'' AND r.lease_owner=p_attempt AND r.status='running'
      AND r.locked_until>statement_timestamp() AND fugue_backup_execution.owner_v1()='worker'
      AND r.target_type='data-workspace'
      AND COALESCE(r.tenant_id,r.target_tenant_id,w.tenant_id) IS NOT DISTINCT FROM w.tenant_id
      AND COALESCE(r.project_id,r.target_project_id,w.project_id) IS NOT DISTINCT FROM w.project_id
      AND COALESCE(NULLIF(r.target_json->>'workspace_id',''),r.target_json->>'name') IN (w.id,w.name,w.slug)
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_execution.workspace_snapshot_v1(p_run text,p_attempt text,p_workspace text,p_version text)
RETURNS SETOF public.fugue_data_snapshots
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
    SELECT s.* FROM fugue_backup_execution.claim_workspace_v1(p_run,p_attempt,p_workspace) w
    JOIN public.fugue_data_snapshots s ON s.workspace_id=w.id
    WHERE s.deleted_at IS NULL AND (lower(trim(p_version))='latest' OR s.id=p_version OR s.version=p_version)
    ORDER BY s.created_at DESC,s.id DESC LIMIT 1
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_execution.create_workspace_snapshot_v1(p_run text,p_attempt text,p_workspace text,
    p_id text,p_version text,p_source text,p_digest text,p_manifest jsonb,p_assets integer,p_files integer,p_bytes bigint)
RETURNS SETOF public.fugue_data_snapshots
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
DECLARE
    workspace public.fugue_data_workspaces;
    source public.fugue_data_snapshots;
    created public.fugue_data_snapshots;
    created_now timestamptz;
    entry_list jsonb;
    requested_version text;
    note text;
BEGIN
    IF NOT fugue_backup_execution.worker_admitted_v1() OR COALESCE(p_id,'')='' OR COALESCE(p_version,'')='' OR lower(p_version)='latest'
       OR NOT pg_try_advisory_xact_lock(hashtextextended('fugue-data-references-v1',0)) THEN
        RETURN;
    END IF;
    SELECT w.* INTO workspace FROM fugue_backup_execution.claim_workspace_v1(p_run,p_attempt,p_workspace) w;
    IF NOT FOUND OR EXISTS (
        SELECT 1 FROM public.fugue_storage_maintenance_jobs j
        WHERE j.kind='workspace-retire' AND j.scope_id=p_workspace AND j.body->>'execute'='true'
    ) THEN
        RETURN;
    END IF;
    SELECT version INTO requested_version FROM public.fugue_backup_runs WHERE id=p_run FOR UPDATE;
    IF NOT EXISTS (SELECT 1 FROM public.fugue_backup_runs WHERE id=p_run AND status='running' AND lease_owner=p_attempt
                   AND locked_until>clock_timestamp())
       OR (trim(requested_version)<>'' AND trim(requested_version)<>p_version) THEN
        RETURN;
    END IF;
    SELECT s.* INTO source FROM public.fugue_data_snapshots s WHERE s.workspace_id=p_workspace AND s.deleted_at IS NULL
        ORDER BY s.created_at DESC,s.id DESC LIMIT 1;
    IF source.id IS DISTINCT FROM NULLIF(p_source,'') OR (source.id IS NOT NULL AND trim(requested_version)='') THEN
        RETURN;
    END IF;
    entry_list := COALESCE(source.manifest_json->'entries','[]'::jsonb);
    IF jsonb_typeof(p_manifest) IS DISTINCT FROM 'object' OR p_manifest->'entries' IS DISTINCT FROM entry_list
       OR p_manifest->>'workspace_id' IS DISTINCT FROM p_workspace OR p_manifest->>'snapshot_id' IS DISTINCT FROM p_id
       OR p_manifest->>'digest' IS DISTINCT FROM p_digest
       OR p_assets IS DISTINCT FROM COALESCE(source.asset_count,0) OR p_files IS DISTINCT FROM COALESCE(source.file_count,0)
       OR p_bytes IS DISTINCT FROM COALESCE(source.total_bytes,0) THEN
        RETURN;
    END IF;
    note := CASE WHEN source.id IS NULL THEN 'created by Fugue backup policy because no data workspace snapshot existed'
                ELSE 'created by Fugue backup policy from latest data workspace snapshot ' || source.id END;
    created_now := clock_timestamp();
    INSERT INTO public.fugue_data_snapshots AS d (id,tenant_id,project_id,workspace_id,version,message,manifest_digest,manifest_json,
        asset_count,file_count,total_bytes,created_by,created_at)
    VALUES (p_id,workspace.tenant_id,workspace.project_id,p_workspace,p_version,note,p_digest,p_manifest,
        p_assets,p_files,p_bytes,'backup-worker',created_now)
    ON CONFLICT DO NOTHING RETURNING d.* INTO created;
    IF NOT FOUND THEN
        RETURN;
    END IF;
    -- Entries are empty or an exact copy. No additional blob contributes to used_bytes.
    UPDATE public.fugue_data_workspaces SET updated_at=created_now WHERE id=p_workspace;
    RETURN NEXT created;
END
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_execution.app_v1(p_app_id text)
RETURNS jsonb
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
    SELECT jsonb_build_object('id',a.id,'tenant_id',a.tenant_id,'project_id',a.project_id,'name',a.name,
        'spec',jsonb_strip_nulls(jsonb_build_object(
            'runtime_id',a.spec_json->'runtime_id','replicas',a.spec_json->'replicas','workload_generation',a.spec_json->'workload_generation',
            'volume_replication',CASE WHEN jsonb_typeof(a.spec_json->'volume_replication')='object' THEN
                jsonb_build_object('mode',a.spec_json->'volume_replication'->'mode') END,
            'failover',CASE WHEN jsonb_typeof(a.spec_json->'failover')='object' THEN '{}'::jsonb END,
            'postgres',fugue_backup_execution.postgres_metadata_v1(a.spec_json->'postgres'),
            'persistent_storage',CASE WHEN jsonb_typeof(a.spec_json->'persistent_storage')='object' THEN
                jsonb_build_object('mode',a.spec_json->'persistent_storage'->'mode',
                    'storage_class_name',a.spec_json->'persistent_storage'->'storage_class_name',
                    'capacity_scope',a.spec_json->'persistent_storage'->'capacity_scope',
                    'storage_reservation',a.spec_json->'persistent_storage'->'storage_reservation',
                    'writer_policy',a.spec_json->'persistent_storage'->'writer_policy',
                    'shared_sub_path',a.spec_json->'persistent_storage'->'shared_sub_path',
                    'claim_name',a.spec_json->'persistent_storage'->'claim_name') END,
            'workspace',CASE WHEN jsonb_typeof(a.spec_json->'workspace')='object' THEN
                jsonb_build_object('mount_path',a.spec_json->'workspace'->'mount_path',
                    'storage_class_name',a.spec_json->'workspace'->'storage_class_name') END)),
        'status',jsonb_build_object('phase',a.status_json->'phase','current_runtime_id',a.status_json->'current_runtime_id',
            'current_replicas',a.status_json->'current_replicas'),
        'backing_services',services.items,'bindings',services.bindings)
    FROM public.fugue_apps a
    CROSS JOIN LATERAL (
        SELECT jsonb_agg(jsonb_build_object('id',s.id,'owner_app_id',s.owner_app_id,'name',s.name,
                   'type',s.type,'provisioner',s.provisioner,'status',s.status,
                   'spec',jsonb_build_object('postgres',fugue_backup_execution.postgres_metadata_v1(s.spec_json->'postgres')))
                   ORDER BY s.created_at,s.id) AS items,
               jsonb_agg(jsonb_build_object('id',b.id,'app_id',b.app_id,'service_id',b.service_id)
                   ORDER BY b.created_at,b.id) AS bindings
        FROM public.fugue_service_bindings b JOIN public.fugue_backing_services s ON s.id=b.service_id
        WHERE b.app_id=a.id AND b.tenant_id=a.tenant_id AND s.tenant_id=a.tenant_id
          AND lower(trim(s.type))='postgres' AND lower(trim(s.provisioner)) IN ('','managed')
          AND lower(trim(s.status))<>'deleted'
    ) AS services
    WHERE a.id=p_app_id AND fugue_backup_execution.owner_v1()='worker'
      AND (EXISTS (
          SELECT 1 FROM public.fugue_backup_policies p
          WHERE (p.app_id=a.id OR p.target_app_id=a.id) AND p.enabled AND p.status='active'
            AND p.target_type IN ('app-database','persistent-storage')
            AND COALESCE(p.tenant_id,p.target_tenant_id,a.tenant_id)=a.tenant_id
            AND COALESCE(p.project_id,p.target_project_id,a.project_id)=a.project_id
      ) OR EXISTS (
          SELECT 1 FROM public.fugue_backup_runs r
          WHERE (r.app_id=a.id OR r.target_app_id=a.id) AND r.status IN ('pending','running','failed')
            AND r.target_type IN ('app-database','persistent-storage')
            AND COALESCE(r.tenant_id,r.target_tenant_id,a.tenant_id)=a.tenant_id
            AND COALESCE(r.project_id,r.target_project_id,a.project_id)=a.project_id
      ))
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_execution.claim_postgres_password_v1(p_run_id text,p_attempt text)
RETURNS text
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
    SELECT CASE WHEN jsonb_typeof(a.spec_json->'postgres')='object' THEN a.spec_json->'postgres'->>'password'
                ELSE owned.password END
    FROM public.fugue_backup_runs r
    JOIN public.fugue_apps a ON a.id=COALESCE(NULLIF(r.app_id,''),NULLIF(r.target_app_id,''),r.target_json->>'app_id')
    LEFT JOIN public.fugue_backup_policies p ON p.id=r.policy_id
    LEFT JOIN LATERAL (
        SELECT s.spec_json->'postgres'->>'password' AS password
        FROM public.fugue_service_bindings b JOIN public.fugue_backing_services s ON s.id=b.service_id
        WHERE b.app_id=a.id AND b.tenant_id=a.tenant_id AND s.tenant_id=a.tenant_id
          AND lower(trim(s.type))='postgres' AND lower(trim(s.provisioner)) IN ('','managed')
          AND lower(trim(s.status))<>'deleted' AND jsonb_typeof(s.spec_json->'postgres')='object'
          AND (s.owner_app_id IS NULL OR s.owner_app_id=a.id)
        ORDER BY (s.owner_app_id=a.id) DESC NULLS LAST,s.created_at,s.id LIMIT 1
    ) AS owned ON true
    WHERE r.id=p_run_id AND p_attempt<>'' AND r.lease_owner=p_attempt AND r.status='running'
      AND r.locked_until>statement_timestamp() AND fugue_backup_execution.owner_v1()='worker'
      AND r.target_type='app-database'
      AND COALESCE(NULLIF(lower(trim(CASE WHEN p.id IS NULL THEN r.target_json->>'engine' ELSE p.target_json->>'engine' END)),''),
                   'logical-pgdump')='logical-pgdump'
      AND COALESCE(NULLIF(r.tenant_id,''),NULLIF(r.target_tenant_id,''),a.tenant_id)=a.tenant_id
      AND COALESCE(NULLIF(r.project_id,''),NULLIF(r.target_project_id,''),a.project_id)=a.project_id
      AND COALESCE(NULLIF(r.target_json->>'app_id',''),a.id)=a.id
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_execution.finish_v1(p_run_id text, p_attempt text,
    p_status text, p_bytes bigint, p_count integer, p_code text, p_message text)
RETURNS SETOF public.fugue_backup_runs
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
DECLARE
    finished public.fugue_backup_runs;
    finished_at_now timestamptz;
BEGIN
    IF COALESCE(p_attempt,'')='' OR p_status IS NULL OR p_status NOT IN ('succeeded','failed') OR
       p_bytes IS NULL OR p_bytes<0 OR p_count IS NULL OR p_count<0 OR
       NOT fugue_backup_execution.worker_admitted_v1() THEN
        RETURN;
    END IF;
    finished_at_now := clock_timestamp();
    UPDATE public.fugue_backup_runs r
    SET status=p_status, locked_until=NULL, heartbeat_at=finished_at_now, bytes_written=p_bytes,
        artifact_count=p_count, error_code=COALESCE(p_code,''), error_message=COALESCE(p_message,''),
        updated_at=finished_at_now, finished_at=finished_at_now
    WHERE r.id=p_run_id AND r.status='running' AND r.lease_owner=p_attempt AND r.locked_until>=clock_timestamp()
    RETURNING r.* INTO finished;
    IF NOT FOUND THEN
        RETURN;
    END IF;
    IF finished.status='succeeded' AND finished.policy_id IS NOT NULL THEN
        UPDATE public.fugue_backup_policies
        SET last_successful_run_id=finished.id, last_successful_at=finished_at_now, updated_at=finished_at_now
        WHERE id=finished.policy_id;
    END IF;
    RETURN NEXT finished;
END
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_execution.has_artifact_v1(p_run_id text)
RETURNS boolean
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
    SELECT EXISTS (SELECT 1 FROM public.fugue_backup_artifacts a WHERE a.run_id=p_run_id)
    WHERE fugue_backup_execution.owner_v1()='worker'
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_execution.longhorn_result_v1(p_run_id text,p_attempt text)
RETURNS SETOF public.fugue_backup_artifacts
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
    SELECT a.* FROM public.fugue_backup_artifacts a
    JOIN public.fugue_backup_runs r ON r.id=a.run_id AND r.backend_id=a.backend_id AND a.target_type=r.target_type
    WHERE fugue_backup_execution.owner_v1()='worker' AND r.id=p_run_id AND r.lease_owner=p_attempt
      AND r.status='running' AND r.locked_until>statement_timestamp()
      AND a.kind='longhorn-snapshot' AND a.status='active' AND a.deleted_at IS NULL AND a.physical_deleted_at IS NULL
      AND a.manifest_object_key<>'' AND COALESCE(a.manifest_json->'metadata'->>'longhorn_backup_url','')<>''
    ORDER BY a.created_at,a.id LIMIT 1
$function$;

CREATE OR REPLACE FUNCTION fugue_backup_execution.record_artifact_v1(p_attempt text,p_artifact jsonb)
RETURNS SETOF public.fugue_backup_artifacts
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
DECLARE
    claim public.fugue_backup_runs;
    artifact public.fugue_backup_artifacts;
    target jsonb := p_artifact->'target';
BEGIN
    IF COALESCE(p_attempt,'')='' OR NOT fugue_backup_execution.worker_admitted_v1() THEN
        RETURN;
    END IF;
    IF target->>'type'='data-workspace' THEN
        IF NOT pg_try_advisory_xact_lock(hashtextextended('fugue-data-references-v1',0)) THEN
            RETURN;
        END IF;
        IF EXISTS (SELECT 1 FROM public.fugue_storage_maintenance_jobs j
            WHERE j.kind='workspace-retire' AND j.body->>'execute'='true'
              AND j.scope_id IN (target->>'workspace_id',target->>'name')) THEN
            RETURN;
        END IF;
    END IF;
    SELECT r.* INTO claim FROM public.fugue_backup_runs r
    WHERE r.id=p_artifact->>'run_id' AND r.status='running' AND r.lease_owner=p_attempt AND r.locked_until>=clock_timestamp()
    FOR UPDATE;
    IF NOT FOUND OR claim.locked_until<clock_timestamp() OR
       (p_artifact->>'backend_id') IS DISTINCT FROM claim.backend_id OR
       (p_artifact->>'policy_id') IS DISTINCT FROM claim.policy_id OR
       (target->>'type') IS DISTINCT FROM claim.target_type OR
       (claim.target_type='persistent-storage' AND claim.target_json->>'engine'='longhorn-snapshot' AND (
          target->>'policy_revision' IS DISTINCT FROM claim.target_json->>'policy_revision' OR
          target->>'source_revision' IS DISTINCT FROM claim.target_json->>'source_revision' OR
          target->>'source_id' IS DISTINCT FROM claim.target_json->>'source_id' OR
          COALESCE(length(target->>'source_revision'),0)<>64 OR
          p_artifact->>'kind' IS DISTINCT FROM 'longhorn-snapshot' OR
          p_artifact->'manifest'->'target' IS DISTINCT FROM target OR
          p_artifact->'manifest'->'metadata'->>'manifest_version' IS DISTINCT FROM '2' OR
          COALESCE(length(p_artifact->'manifest'->'metadata'->>'config_sha256'),0)<>64 OR
          p_artifact->>'manifest_object_key' IS DISTINCT FROM concat_ws('/','apps',claim.tenant_id,claim.project_id,claim.app_id,claim.id,'persistent-storage','manifest.json'))) OR
       (claim.tenant_id IS NOT NULL AND (p_artifact->>'tenant_id') IS DISTINCT FROM claim.tenant_id) OR
       (claim.project_id IS NOT NULL AND (p_artifact->>'project_id') IS DISTINCT FROM claim.project_id) OR
       (claim.app_id IS NOT NULL AND (p_artifact->>'app_id') IS DISTINCT FROM claim.app_id) THEN
        RETURN;
    END IF;
    INSERT INTO public.fugue_backup_artifacts AS a (id,run_id,policy_id,tenant_id,project_id,app_id,target_type,
        target_tenant_id,target_project_id,target_app_id,target_json,backend_id,kind,version,object_key,manifest_object_key,
        sha256,size_bytes,logical_bytes,status,protected,billable,billing_class,manifest_digest,manifest_json,created_at)
    VALUES (p_artifact->>'id',claim.id,claim.policy_id,p_artifact->>'tenant_id',p_artifact->>'project_id',p_artifact->>'app_id',claim.target_type,
        target->>'tenant_id',target->>'project_id',target->>'app_id',target,claim.backend_id,p_artifact->>'kind',COALESCE(p_artifact->>'version',''),
        COALESCE(p_artifact->>'object_key',''),COALESCE(p_artifact->>'manifest_object_key',''),COALESCE(p_artifact->>'sha256',''),
        (p_artifact->>'size_bytes')::bigint,(p_artifact->>'logical_bytes')::bigint,'active',(p_artifact->>'protected')::boolean,
        (p_artifact->>'billable')::boolean,COALESCE(p_artifact->>'billing_class',''),p_artifact->>'manifest_digest',p_artifact->'manifest',
        (p_artifact->>'created_at')::timestamptz)
    ON CONFLICT (id) DO NOTHING RETURNING a.* INTO artifact;
    IF NOT FOUND THEN
        RETURN;
    END IF;
    UPDATE public.fugue_backup_runs r
    SET artifact_count=r.artifact_count+1,bytes_written=r.bytes_written+artifact.size_bytes,
        logical_bytes=r.logical_bytes+artifact.logical_bytes,updated_at=clock_timestamp()
    WHERE r.id=claim.id;
    RETURN NEXT artifact;
END
$function$;

REVOKE ALL ON FUNCTION fugue_backup_execution.owner_v1() FROM PUBLIC;
REVOKE ALL ON FUNCTION fugue_backup_execution.run_v1(text) FROM PUBLIC;
REVOKE ALL ON FUNCTION fugue_backup_execution.worker_admitted_v1() FROM PUBLIC;
REVOKE ALL ON FUNCTION fugue_backup_execution.pending_v1(text,integer) FROM PUBLIC;
REVOKE ALL ON FUNCTION fugue_backup_execution.policy_v1(text) FROM PUBLIC;
REVOKE ALL ON FUNCTION fugue_backup_execution.policies_v1(text,integer) FROM PUBLIC;
REVOKE ALL ON FUNCTION fugue_backup_execution.retryable_v1(public.fugue_backup_runs) FROM PUBLIC;
REVOKE ALL ON FUNCTION fugue_backup_execution.retries_to_publish_v1(integer) FROM PUBLIC;
REVOKE ALL ON FUNCTION fugue_backup_execution.repair_schedule_v1(text,text,text,text,timestamptz,text,timestamptz,timestamptz) FROM PUBLIC;
REVOKE ALL ON FUNCTION fugue_backup_execution.enqueue_v1(text,text,text,text,jsonb,text,timestamptz,timestamptz,timestamptz) FROM PUBLIC;
REVOKE ALL ON FUNCTION fugue_backup_execution.expired_v1(integer) FROM PUBLIC;
REVOKE ALL ON FUNCTION fugue_backup_execution.recover_v1(text,text,timestamptz,timestamptz,timestamptz,timestamptz) FROM PUBLIC;
REVOKE ALL ON FUNCTION fugue_backup_execution.claim_v1(text,text) FROM PUBLIC;
REVOKE ALL ON FUNCTION fugue_backup_execution.heartbeat_v1(text,text) FROM PUBLIC;
REVOKE ALL ON FUNCTION fugue_backup_execution.claim_backend_v1(text,text) FROM PUBLIC;
REVOKE ALL ON FUNCTION fugue_backup_execution.postgres_metadata_v1(jsonb) FROM PUBLIC;
REVOKE ALL ON FUNCTION fugue_backup_execution.backend_scope_v1(text,text) FROM PUBLIC;
REVOKE ALL ON FUNCTION fugue_backup_execution.project_scope_v1(text) FROM PUBLIC;
REVOKE ALL ON FUNCTION fugue_backup_execution.runtime_scope_v1(text,text) FROM PUBLIC;
REVOKE ALL ON FUNCTION fugue_backup_execution.workspace_scope_v1(text,text,text) FROM PUBLIC;
REVOKE ALL ON FUNCTION fugue_backup_execution.claim_workspace_v1(text,text,text) FROM PUBLIC;
REVOKE ALL ON FUNCTION fugue_backup_execution.workspace_snapshot_v1(text,text,text,text) FROM PUBLIC;
REVOKE ALL ON FUNCTION fugue_backup_execution.create_workspace_snapshot_v1(text,text,text,text,text,text,text,jsonb,integer,integer,bigint) FROM PUBLIC;
REVOKE ALL ON FUNCTION fugue_backup_execution.app_v1(text) FROM PUBLIC;
REVOKE ALL ON FUNCTION fugue_backup_execution.claim_postgres_password_v1(text,text) FROM PUBLIC;
REVOKE ALL ON FUNCTION fugue_backup_execution.finish_v1(text,text,text,bigint,integer,text,text) FROM PUBLIC;
REVOKE ALL ON FUNCTION fugue_backup_execution.has_artifact_v1(text) FROM PUBLIC;
REVOKE ALL ON FUNCTION fugue_backup_execution.longhorn_result_v1(text,text) FROM PUBLIC;
REVOKE ALL ON FUNCTION fugue_backup_execution.record_artifact_v1(text,jsonb) FROM PUBLIC;

DO $grant$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname='fugue_backup_execution_worker') THEN
        GRANT USAGE ON SCHEMA fugue_backup_execution TO fugue_backup_execution_worker;
        GRANT EXECUTE ON FUNCTION fugue_backup_execution.owner_v1() TO fugue_backup_execution_worker;
        GRANT EXECUTE ON FUNCTION fugue_backup_execution.run_v1(text) TO fugue_backup_execution_worker;
        GRANT EXECUTE ON FUNCTION fugue_backup_execution.pending_v1(text,integer) TO fugue_backup_execution_worker;
        GRANT EXECUTE ON FUNCTION fugue_backup_execution.policy_v1(text) TO fugue_backup_execution_worker;
        GRANT EXECUTE ON FUNCTION fugue_backup_execution.policies_v1(text,integer) TO fugue_backup_execution_worker;
        GRANT EXECUTE ON FUNCTION fugue_backup_execution.retries_to_publish_v1(integer) TO fugue_backup_execution_worker;
        GRANT EXECUTE ON FUNCTION fugue_backup_execution.repair_schedule_v1(text,text,text,text,timestamptz,text,timestamptz,timestamptz) TO fugue_backup_execution_worker;
        GRANT EXECUTE ON FUNCTION fugue_backup_execution.enqueue_v1(text,text,text,text,jsonb,text,timestamptz,timestamptz,timestamptz) TO fugue_backup_execution_worker;
        GRANT EXECUTE ON FUNCTION fugue_backup_execution.expired_v1(integer) TO fugue_backup_execution_worker;
        GRANT EXECUTE ON FUNCTION fugue_backup_execution.recover_v1(text,text,timestamptz,timestamptz,timestamptz,timestamptz) TO fugue_backup_execution_worker;
        GRANT EXECUTE ON FUNCTION fugue_backup_execution.claim_v1(text,text) TO fugue_backup_execution_worker;
        GRANT EXECUTE ON FUNCTION fugue_backup_execution.heartbeat_v1(text,text) TO fugue_backup_execution_worker;
        GRANT EXECUTE ON FUNCTION fugue_backup_execution.claim_backend_v1(text,text) TO fugue_backup_execution_worker;
        GRANT EXECUTE ON FUNCTION fugue_backup_execution.backend_scope_v1(text,text) TO fugue_backup_execution_worker;
        GRANT EXECUTE ON FUNCTION fugue_backup_execution.project_scope_v1(text) TO fugue_backup_execution_worker;
        GRANT EXECUTE ON FUNCTION fugue_backup_execution.runtime_scope_v1(text,text) TO fugue_backup_execution_worker;
        GRANT EXECUTE ON FUNCTION fugue_backup_execution.workspace_scope_v1(text,text,text) TO fugue_backup_execution_worker;
        GRANT EXECUTE ON FUNCTION fugue_backup_execution.workspace_snapshot_v1(text,text,text,text) TO fugue_backup_execution_worker;
        GRANT EXECUTE ON FUNCTION fugue_backup_execution.create_workspace_snapshot_v1(text,text,text,text,text,text,text,jsonb,integer,integer,bigint) TO fugue_backup_execution_worker;
        GRANT EXECUTE ON FUNCTION fugue_backup_execution.app_v1(text) TO fugue_backup_execution_worker;
        GRANT EXECUTE ON FUNCTION fugue_backup_execution.claim_postgres_password_v1(text,text) TO fugue_backup_execution_worker;
        GRANT EXECUTE ON FUNCTION fugue_backup_execution.finish_v1(text,text,text,bigint,integer,text,text) TO fugue_backup_execution_worker;
        GRANT EXECUTE ON FUNCTION fugue_backup_execution.has_artifact_v1(text) TO fugue_backup_execution_worker;
        GRANT EXECUTE ON FUNCTION fugue_backup_execution.longhorn_result_v1(text,text) TO fugue_backup_execution_worker;
        GRANT EXECUTE ON FUNCTION fugue_backup_execution.record_artifact_v1(text,jsonb) TO fugue_backup_execution_worker;
    END IF;
END
$grant$;
COMMIT;
