DO $handoff$
BEGIN
    IF NOT pg_try_advisory_xact_lock(315609238744311::bigint) THEN
        RAISE EXCEPTION 'signed heartbeat retention lock is busy' USING ERRCODE = '55P03';
    END IF;
    IF NOT EXISTS (SELECT FROM pg_trigger
        WHERE tgrelid = 'public.fugue_audit_events'::regclass
          AND tgname = 'fugue_heartbeat_retention_delete_fence_v1' AND tgenabled = 'A' AND tgtype = 11
          AND tgfoid = 'fugue_observation_maintenance.fence_heartbeat_retention_delete_v1()'::regprocedure) THEN
        RAISE EXCEPTION 'signed heartbeat retention fence is invalid';
    END IF;
    INSERT INTO public.fugue_meta (key,value,updated_at)
    VALUES ('observation-retention/heartbeat-writer/v1','worker',clock_timestamp())
    ON CONFLICT(key) DO NOTHING;
    IF NOT EXISTS (SELECT FROM public.fugue_meta
        WHERE key='observation-retention/heartbeat-writer/v1' AND value='worker' AND updated_at IS NOT NULL) THEN
        RAISE EXCEPTION 'signed heartbeat retention owner is outside the forward-only transition';
    END IF;
END;
$handoff$;
