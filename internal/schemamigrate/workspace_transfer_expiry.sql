-- No role, permissions, or owner change is installed with this capability.
CREATE SCHEMA fugue_workspace_transfer_expiry;

CREATE FUNCTION fugue_workspace_transfer_expiry.claim_v1(
    p_job text,p_version timestamptz,p_token uuid,p_execute boolean)
RETURNS boolean
LANGUAGE sql VOLATILE SET search_path = pg_catalog
AS $function$
    SELECT fugue_workspace_maintenance.admitted_v1() AND EXISTS (
        SELECT FROM public.fugue_storage_maintenance_jobs j
        WHERE j.id=p_job AND j.updated_at=p_version AND j.kind='transfer-expiry'
          AND j.scope_id='' AND j.status='running'
          AND (p_execute=false OR j.body->>'execute'='true')
          AND j.body->'_workspace_claim'=jsonb_build_object('pid',pg_backend_pid(),'token',p_token,'start',
              extract(epoch FROM pg_postmaster_start_time()))
          AND (j.body->>'retry_at')::timestamptz>clock_timestamp()
    )
$function$;

CREATE FUNCTION fugue_workspace_transfer_expiry.list_v1(p_job text,p_version timestamptz,p_token uuid)
RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
DECLARE
    moment timestamptz := statement_timestamp();
BEGIN
    IF NOT fugue_workspace_transfer_expiry.claim_v1(p_job,p_version,p_token,false) THEN
        RETURN NULL;
    END IF;
    RETURN COALESCE((
        SELECT jsonb_agg(jsonb_build_object('id',t.id,'updated_at',t.updated_at) ORDER BY t.updated_at,t.id)
        FROM (
            SELECT id,updated_at FROM public.fugue_data_transfers
            WHERE direction IN ('upload','download') AND (
                (status IN ('planned','running') AND updated_at<moment-interval '720 hours'
                  AND (expires_at IS NULL OR expires_at<moment))
                OR (status='canceled' AND error_code='idle_retired' AND plan_blobs_json NOT IN ('[]'::jsonb,'null'::jsonb))
            )
            ORDER BY updated_at,id LIMIT 20
        ) t
    ),'[]'::jsonb);
END
$function$;

CREATE FUNCTION fugue_workspace_transfer_expiry.prepare_v1(
    p_job text,p_version timestamptz,p_token uuid,p_id text,p_observed timestamptz)
RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
DECLARE
    moment timestamptz := statement_timestamp();
    t public.fugue_data_transfers%ROWTYPE;
    blobs jsonb;
BEGIN
    IF NOT fugue_workspace_transfer_expiry.claim_v1(p_job,p_version,p_token,true) THEN
        RETURN NULL;
    END IF;
    IF NOT pg_try_advisory_xact_lock(hashtextextended('fugue-data-references-v1',0)) THEN
        RETURN '{"state":"busy"}'::jsonb;
    END IF;
    SELECT * INTO t FROM public.fugue_data_transfers d
    WHERE d.id=p_id AND d.updated_at=p_observed AND d.direction IN ('upload','download')
      AND ((d.status IN ('planned','running') AND d.updated_at<moment-interval '720 hours'
             AND (d.expires_at IS NULL OR d.expires_at<moment))
           OR (d.status='canceled' AND d.error_code='idle_retired' AND d.plan_blobs_json NOT IN ('[]'::jsonb,'null'::jsonb)))
    FOR UPDATE NOWAIT;
    IF NOT FOUND THEN
        RETURN '{"state":"stale"}'::jsonb;
    END IF;
    -- The foreground transfer store marshals a nil Go slice as JSON null.
    -- It never contained provider handles, just like an empty plan array.
    IF t.plan_blobs_json='null'::jsonb THEN
        t.plan_blobs_json := '[]'::jsonb;
    END IF;
    IF jsonb_typeof(t.plan_blobs_json)<>'array' THEN
        RETURN '{"state":"invalid"}'::jsonb;
    END IF;
    SELECT COALESCE(jsonb_agg(CASE WHEN jsonb_typeof(b)<>'object' THEN 'null'::jsonb
        ELSE jsonb_build_object('object_key',b->'object_key',
            'upload_id',b->'upload_id','upload_mode',b->'upload_mode') END), '[]'::jsonb)
    INTO blobs
    FROM jsonb_array_elements(t.plan_blobs_json) b
    WHERE jsonb_typeof(b)<>'object' OR b ? 'upload_id' OR b->>'upload_mode'='multipart';
    IF t.status<>'canceled' THEN
        UPDATE public.fugue_data_transfers d
        SET status='canceled',error_code='idle_retired',
            error_message='retired after 30 days without activity; authorization expiry alone does not expire a task',
            updated_at=moment,finished_at=moment
        WHERE d.id=t.id;
        t.updated_at := moment;
    END IF;
    RETURN jsonb_build_object('state','canceled','updated_at',t.updated_at,
        'created_at',t.created_at,'direction',t.direction,
        'backend_id',t.target,'tenant_id',COALESCE(t.tenant_id,''),
        'clear_plan',t.plan_blobs_json<>'[]'::jsonb,'blobs',blobs);
END
$function$;

CREATE FUNCTION fugue_workspace_transfer_expiry.clear_v1(
    p_job text,p_version timestamptz,p_token uuid,p_id text,p_canceled timestamptz)
RETURNS text
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $function$
BEGIN
    IF NOT fugue_workspace_transfer_expiry.claim_v1(p_job,p_version,p_token,true) THEN
        RETURN 'unclaimed';
    END IF;
    IF NOT pg_try_advisory_xact_lock(hashtextextended('fugue-data-references-v1',0)) THEN
        RETURN 'busy';
    END IF;
    UPDATE public.fugue_data_transfers d
    SET plan_blobs_json='[]'::jsonb,updated_at=greatest(statement_timestamp(),d.updated_at+interval '1 microsecond')
    WHERE d.id=p_id AND d.updated_at=p_canceled AND d.direction IN ('upload','download')
      AND d.status='canceled' AND d.error_code='idle_retired'
      AND jsonb_typeof(d.plan_blobs_json)='array' AND d.plan_blobs_json<>'[]'::jsonb;
    IF NOT FOUND THEN
        RETURN 'stale';
    END IF;
    RETURN 'cleared';
END
$function$;

REVOKE ALL ON SCHEMA fugue_workspace_transfer_expiry FROM PUBLIC;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA fugue_workspace_transfer_expiry FROM PUBLIC;
