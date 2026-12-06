CREATE SCHEMA fugue_workspace_maintenance;

CREATE FUNCTION fugue_workspace_maintenance.owner_v1()
RETURNS text
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
    SELECT COALESCE((SELECT value FROM public.fugue_meta WHERE key='storage-maintenance-writer/v1'),'api')
$function$;

CREATE FUNCTION fugue_workspace_maintenance.admitted_v1()
RETURNS boolean
LANGUAGE sql VOLATILE SET search_path = pg_catalog
AS $function$
    SELECT current_setting('transaction_isolation')='read committed'
      AND fugue_workspace_maintenance.owner_v1()='worker'
      AND EXISTS (
        SELECT FROM pg_locks l
        CROSS JOIN (SELECT hashtextextended('fugue-storage-maintenance-v1',0) AS k) fence
        WHERE l.locktype='advisory' AND l.pid=pg_backend_pid() AND l.objsubid=1
          AND l.mode='ExclusiveLock' AND l.granted
          AND l.classid::bigint=((fence.k >> 32) & 4294967295)
          AND l.objid::bigint=(fence.k & 4294967295)
      )
$function$;

-- This first write capability is limited to the idle-transfer queue. It
-- cannot see plan handles, credentials, other workspace jobs or backup jobs.
-- The active writer must stay API until all workspace lanes are supported.
CREATE FUNCTION fugue_workspace_maintenance.next_transfer_expiry_v1(p_new_id text)
RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
DECLARE
    moment timestamptz := statement_timestamp();
    job jsonb;
BEGIN
    IF p_new_id IS NULL OR p_new_id !~ '^storage_job_[0-9]{1,12}_[0-9a-f]{12}$'
       OR NOT fugue_workspace_maintenance.admitted_v1() THEN
        RETURN NULL;
    END IF;
    -- An explicit foreground preview remains distinguishable by execute.
    -- Keep its place in the queue, but never treat it as a completed sweep.
    IF NOT EXISTS (
        SELECT FROM public.fugue_storage_maintenance_jobs j
        WHERE j.kind='transfer-expiry' AND j.scope_id='' AND (
              j.status IN ('queued','running','retrying')
              OR (j.body->>'execute'='true' AND (j.body->>'created_at')::timestamptz>moment-interval '15 minutes')
        )
    ) THEN
        INSERT INTO public.fugue_storage_maintenance_jobs(id,kind,scope_id,status,updated_at,body)
        VALUES(p_new_id,'transfer-expiry','','queued',moment,
               jsonb_build_object('id',p_new_id,'kind','transfer-expiry','execute',true,'status','queued',
                                  'attempts',0,'created_at',moment,'updated_at',moment))
        ON CONFLICT DO NOTHING;
    END IF;
    UPDATE public.fugue_storage_maintenance_jobs j
    SET status='running', updated_at=greatest(moment,j.updated_at+interval '1 microsecond'),
        body=j.body || jsonb_build_object('status','running','attempts',(j.body->>'attempts')::integer+1,
             'retry_at',moment+interval '5 minutes','updated_at',greatest(moment,j.updated_at+interval '1 microsecond'),
             '_workspace_claim',jsonb_build_object('pid',pg_backend_pid(),'token',gen_random_uuid(),'start',
                 extract(epoch FROM pg_postmaster_start_time())))
    WHERE j.id=(
        SELECT q.id FROM public.fugue_storage_maintenance_jobs q
        WHERE q.kind='transfer-expiry' AND q.scope_id='' AND q.status IN ('queued','running','retrying')
          AND COALESCE((q.body->>'retry_at')::timestamptz,'-infinity')<=moment
        ORDER BY q.updated_at,q.id LIMIT 1
    )
    RETURNING jsonb_build_object('job',j.body - '_workspace_claim','claim_token',j.body#>>'{_workspace_claim,token}') INTO job;
    RETURN job;
END
$function$;

CREATE FUNCTION fugue_workspace_maintenance.finish_transfer_expiry_v1(
    p_id text,p_claimed timestamptz,p_token uuid,p_status text,p_error text,p_result jsonb)
RETURNS boolean
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
DECLARE
    moment timestamptz := statement_timestamp();
BEGIN
    IF p_status IS NULL OR p_status NOT IN ('succeeded','retrying')
       OR (p_status='retrying' AND COALESCE(p_error,'')='')
       OR (p_status='succeeded' AND COALESCE(p_error,'')<>'')
       OR octet_length(p_error)>1024
       OR (p_result IS NOT NULL AND (jsonb_typeof(p_result)<>'object' OR octet_length(p_result::text)>16384))
       OR NOT fugue_workspace_maintenance.admitted_v1() THEN
        RETURN false;
    END IF;
    UPDATE public.fugue_storage_maintenance_jobs j
    SET status=CASE WHEN p_status='retrying' AND (j.body->>'attempts')::integer>=5 THEN 'failed' ELSE p_status END,
        updated_at=greatest(moment,j.updated_at+interval '1 microsecond'),
        body=(j.body - 'error' - 'result' - 'retry_at' - '_workspace_claim') ||
             jsonb_strip_nulls(jsonb_build_object(
                 'status',CASE WHEN p_status='retrying' AND (j.body->>'attempts')::integer>=5 THEN 'failed' ELSE p_status END,
                 'updated_at',greatest(moment,j.updated_at+interval '1 microsecond'),
                 'error',NULLIF(p_error,''),
                 'retry_at',CASE WHEN p_status='retrying' AND (j.body->>'attempts')::integer<5
                                 THEN moment+((j.body->>'attempts')::integer*interval '1 minute') END
             )) || CASE WHEN p_result IS NULL THEN '{}'::jsonb ELSE jsonb_build_object('result',p_result) END
    WHERE j.id=p_id AND j.updated_at=p_claimed AND j.kind='transfer-expiry' AND j.scope_id='' AND j.status='running'
      AND j.body->'_workspace_claim'=jsonb_build_object('pid',pg_backend_pid(),'token',p_token,'start',
          extract(epoch FROM pg_postmaster_start_time()))
      AND (j.body->>'retry_at')::timestamptz>moment;
    RETURN FOUND;
END
$function$;

REVOKE ALL ON SCHEMA fugue_workspace_maintenance FROM PUBLIC;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA fugue_workspace_maintenance FROM PUBLIC;
