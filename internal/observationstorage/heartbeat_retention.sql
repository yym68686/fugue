-- Install through the bound database administrator. This installs the
-- observation worker interface in standby and leaves the existing writer intact.
BEGIN;
SET LOCAL statement_timeout = '5s';
SET LOCAL lock_timeout = '250ms';
DO $install$
BEGIN
    IF NOT (SELECT rolsuper FROM pg_roles WHERE rolname = CURRENT_USER) OR NOT EXISTS (
        SELECT 1 FROM pg_namespace n JOIN pg_roles r ON r.oid = n.nspowner
        WHERE n.nspname = 'fugue_observation_maintenance' AND r.rolsuper
    ) THEN
        RAISE EXCEPTION 'heartbeat retention requires an administrator-owned maintenance schema';
    END IF;
    IF EXISTS (
        SELECT 1 FROM pg_namespace n,
        LATERAL aclexplode(COALESCE(n.nspacl, acldefault('n', n.nspowner))) a
        LEFT JOIN pg_roles r ON r.oid = a.grantee
        WHERE n.nspname = 'fugue_observation_maintenance' AND a.privilege_type = 'CREATE'
          AND (a.grantee = 0 OR NOT COALESCE(r.rolsuper, false))
    ) THEN
        RAISE EXCEPTION 'heartbeat retention maintenance schema has an unsafe CREATE grant';
    END IF;
END
$install$;

CREATE TABLE IF NOT EXISTS fugue_observation_maintenance.heartbeat_retention_progress (
    one_row boolean PRIMARY KEY CHECK (one_row),
    completed_at timestamptz NOT NULL,
    completed_passes bigint NOT NULL CHECK (completed_passes > 0),
    total_deleted bigint NOT NULL CHECK (total_deleted >= 0),
    integrity_failures bigint NOT NULL CHECK (integrity_failures >= 0)
);
REVOKE ALL ON fugue_observation_maintenance.heartbeat_retention_progress FROM PUBLIC;

CREATE OR REPLACE FUNCTION fugue_observation_maintenance.next_heartbeat_retention_chain_v1()
RETURNS text LANGUAGE sql STABLE SET search_path = pg_catalog AS $chain$
    SELECT chain_id FROM public.fugue_security_audit_chain_state
    WHERE chain_id LIKE 'platform-consumer-heartbeat:%'
      AND chain_id > COALESCE((SELECT value FROM public.fugue_meta
                WHERE key = 'observation-retention/heartbeat-chain-cursor/v1'), '')
    ORDER BY chain_id LIMIT 1;
$chain$;

CREATE OR REPLACE FUNCTION fugue_observation_maintenance.heartbeat_retention_event_v1(event public.fugue_audit_events)
RETURNS jsonb LANGUAGE sql IMMUTABLE SET search_path = pg_catalog AS $event$
    SELECT jsonb_build_object('id', event.id, 'tenant_id', event.tenant_id,
        'actor_type', event.actor_type, 'actor_id', event.actor_id, 'action', event.action,
        'target_type', event.target_type, 'target_id', event.target_id, 'metadata', event.metadata_json,
        'chain_id', event.chain_id, 'chain_sequence', event.chain_sequence,
        'previous_hash', event.previous_hash, 'event_hash', event.event_hash,
        'provenance', event.provenance_json, 'created_at', event.created_at);
$event$;

CREATE OR REPLACE FUNCTION fugue_observation_maintenance.read_heartbeat_retention_v1(batch_rows integer)
RETURNS jsonb LANGUAGE plpgsql VOLATILE PARALLEL UNSAFE SECURITY DEFINER
SET search_path = pg_catalog SET lock_timeout = '100ms' SET work_mem = '2MB'
SET max_parallel_workers_per_gather = '0' AS $read$
DECLARE
    owner text;
    chain text;
    head bigint;
    anchor text;
    events jsonb;
BEGIN
    IF batch_rows IS NULL OR batch_rows NOT BETWEEN 1 AND 1000 THEN
        RAISE EXCEPTION 'invalid heartbeat retention batch size';
    END IF;
    IF NOT pg_try_advisory_xact_lock(315609238744311::bigint) THEN
        RETURN jsonb_build_object('state', 'busy');
    END IF;
    SELECT value INTO owner FROM public.fugue_meta WHERE key = 'observation-retention/heartbeat-writer/v1';
    IF owner IS NULL OR owner = 'api' THEN
        RETURN jsonb_build_object('state', 'standby');
    ELSIF owner <> 'worker' THEN
        RAISE EXCEPTION 'unknown heartbeat retention writer';
    END IF;
    chain := fugue_observation_maintenance.next_heartbeat_retention_chain_v1();
    IF chain IS NULL THEN
        RETURN jsonb_build_object('state', 'wrap');
    END IF;
    SELECT last_sequence INTO head FROM public.fugue_security_audit_chain_state
    WHERE chain_id = chain FOR UPDATE SKIP LOCKED;
    IF NOT FOUND THEN
        RETURN jsonb_build_object('state', 'chain_busy', 'chain', chain);
    END IF;
    SELECT value INTO anchor FROM public.fugue_meta
    WHERE key = 'observation-retention/heartbeat-boundary/' || chain;
    SELECT jsonb_agg(item.body ORDER BY item.seq) INTO events
    FROM (SELECT CASE WHEN e.tenant_id IS NULL AND e.chain_id = 'platform-consumer-heartbeat:' || e.target_id
                    AND e.target_id <> '' AND ((starts_with(e.target_id,'shadow_')
                    AND e.action = 'platform_consumer.shadow_observed' AND e.target_type = 'platform_shadow_consumer')
                    OR (NOT starts_with(e.target_id,'shadow_') AND e.action = 'platform_consumer.heartbeat_accepted'
                    AND e.target_type = 'platform_consumer'))
                 THEN fugue_observation_maintenance.heartbeat_retention_event_v1(e) ELSE '{}'::jsonb END AS body,
                 e.chain_sequence AS seq FROM public.fugue_audit_events e
          WHERE e.chain_id = chain AND e.chain_id <> '' AND e.chain_sequence > 0
          ORDER BY e.chain_sequence LIMIT batch_rows FOR NO KEY UPDATE) item;
    RETURN jsonb_build_object('state','ready','chain',chain,'head',head,'at',transaction_timestamp(),
        'anchor',anchor,'events',events);
END;
$read$;

CREATE OR REPLACE FUNCTION fugue_observation_maintenance.finish_heartbeat_retention_v1(
    chain text, ids text[], heartbeat_days integer, heartbeat_rows integer, integrity_failed boolean
) RETURNS bigint LANGUAGE plpgsql VOLATILE PARALLEL UNSAFE SECURITY DEFINER
SET search_path = pg_catalog SET lock_timeout = '100ms' SET work_mem = '2MB'
SET max_parallel_workers_per_gather = '0' AS $finish$
DECLARE
    head bigint;
    boundary jsonb;
    prior_sequence bigint := 0;
    prior_hash text := '';
    now_at timestamptz := transaction_timestamp();
    n integer := 0;
    removed bigint := 0;
    target text := substr(chain, length('platform-consumer-heartbeat:') + 1);
    expected_kind text := CASE WHEN starts_with(target, 'shadow_') THEN 'platform_shadow_consumer' ELSE 'platform_consumer' END;
    expected_action text := CASE WHEN starts_with(target, 'shadow_') THEN 'platform_consumer.shadow_observed' ELSE 'platform_consumer.heartbeat_accepted' END;
    event public.fugue_audit_events;
BEGIN
    IF chain IS NULL OR ids IS NULL OR cardinality(ids) > 1000 OR integrity_failed IS NULL
       OR (integrity_failed AND cardinality(ids) <> 0)
       OR heartbeat_days IS NULL OR heartbeat_days NOT BETWEEN 1 AND 90
       OR heartbeat_rows IS NULL OR heartbeat_rows NOT BETWEEN 1000 AND 100000 THEN
        RAISE EXCEPTION 'invalid heartbeat retention completion';
    END IF;
    IF NOT pg_try_advisory_xact_lock(315609238744311::bigint) THEN
        RAISE EXCEPTION 'heartbeat retention writer lock unavailable' USING ERRCODE = '55P03';
    END IF;
    IF (SELECT value FROM public.fugue_meta WHERE key = 'observation-retention/heartbeat-writer/v1') IS DISTINCT FROM 'worker'
       OR chain <> COALESCE(fugue_observation_maintenance.next_heartbeat_retention_chain_v1(), '') THEN
        RAISE EXCEPTION 'heartbeat retention completion is stale';
    END IF;
    IF cardinality(ids) > 0 THEN
        IF target = '' THEN
            RAISE EXCEPTION 'heartbeat retention deletion requires a chain';
        END IF;
        SELECT last_sequence INTO STRICT head FROM public.fugue_security_audit_chain_state
        WHERE chain_id = chain FOR UPDATE NOWAIT;
        SELECT value::jsonb INTO boundary FROM public.fugue_meta
        WHERE key = 'observation-retention/heartbeat-boundary/' || chain;
        IF FOUND THEN
            prior_sequence := (boundary->>'chain_sequence')::bigint;
            prior_hash := boundary->>'event_hash';
        END IF;
        FOR event IN SELECT e.* FROM public.fugue_audit_events e
            WHERE e.chain_id = chain AND e.chain_id <> '' AND e.chain_sequence > 0
            ORDER BY e.chain_sequence LIMIT cardinality(ids) FOR UPDATE
        LOOP
            n := n + 1;
            IF event.id IS DISTINCT FROM ids[n] OR event.chain_sequence IS DISTINCT FROM prior_sequence + 1
               OR event.previous_hash IS DISTINCT FROM prior_hash OR event.chain_sequence >= head
               OR event.tenant_id IS NOT NULL OR event.action <> expected_action OR event.target_type <> expected_kind OR event.target_id <> target
               OR event.created_at >= now_at - 24 * interval '1 hour'
               OR (event.created_at >= now_at - heartbeat_days * 24 * interval '1 hour' AND event.chain_sequence > head - heartbeat_rows) THEN
                RAISE EXCEPTION 'heartbeat retention prefix changed or is protected';
            END IF;
            prior_sequence := event.chain_sequence;
            prior_hash := event.event_hash;
        END LOOP;
        IF n <> cardinality(ids) THEN
            RAISE EXCEPTION 'heartbeat retention prefix unavailable';
        END IF;
        boundary := fugue_observation_maintenance.heartbeat_retention_event_v1(event);
        INSERT INTO public.fugue_meta(key,value,updated_at)
        VALUES ('observation-retention/heartbeat-boundary/' || chain, boundary::text, now_at)
        ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value, updated_at=EXCLUDED.updated_at;
        DELETE FROM public.fugue_audit_events
        WHERE id = ANY(ids) AND chain_id = chain AND chain_sequence <= prior_sequence
          AND tenant_id IS NULL AND action = expected_action AND target_type = expected_kind AND target_id = target;
        GET DIAGNOSTICS removed = ROW_COUNT;
        IF removed <> n THEN
            RAISE EXCEPTION 'heartbeat retention deletion no longer matches the boundary';
        END IF;
    END IF;
    INSERT INTO public.fugue_meta(key,value,updated_at)
    VALUES ('observation-retention/heartbeat-chain-cursor/v1', chain, now_at)
    ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value, updated_at=EXCLUDED.updated_at
    WHERE public.fugue_meta.value IS DISTINCT FROM EXCLUDED.value;
    INSERT INTO fugue_observation_maintenance.heartbeat_retention_progress AS progress
        (one_row,completed_at,completed_passes,total_deleted,integrity_failures)
    VALUES (true,now_at,1,removed,integrity_failed::integer)
    ON CONFLICT(one_row) DO UPDATE SET completed_at=EXCLUDED.completed_at,
        completed_passes=progress.completed_passes+1, total_deleted=progress.total_deleted+removed,
        integrity_failures=progress.integrity_failures+integrity_failed::integer;
    RETURN removed;
END;
$finish$;

CREATE OR REPLACE VIEW fugue_observation_maintenance.heartbeat_retention_worker_progress AS
SELECT COALESCE((SELECT value FROM public.fugue_meta WHERE key = 'observation-retention/heartbeat-writer/v1'), 'api') AS owner,
    completed_at, COALESCE(completed_passes,0) AS completed_passes,
    COALESCE(total_deleted,0) AS total_deleted, COALESCE(integrity_failures,0) AS integrity_failures
FROM (SELECT true) AS singleton CROSS JOIN LATERAL (
    SELECT completed_at,completed_passes,total_deleted,integrity_failures
    FROM fugue_observation_maintenance.heartbeat_retention_progress
    UNION ALL SELECT NULL,0,0,0 WHERE NOT EXISTS (SELECT 1 FROM fugue_observation_maintenance.heartbeat_retention_progress)
) AS progress;

-- Once ownership changes, a legacy API without the owner check must fail its
-- transaction before it can commit either an obsolete anchor or a deletion.
-- The bound login goes through the administrator-owned completion function.
CREATE OR REPLACE FUNCTION fugue_observation_maintenance.fence_heartbeat_retention_delete_v1()
RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog AS $fence$
BEGIN
    IF EXISTS (SELECT 1 FROM public.fugue_meta
                WHERE key = 'observation-retention/heartbeat-writer/v1' AND value = 'worker')
       AND NOT (SELECT rolsuper FROM pg_roles WHERE rolname = CURRENT_USER) THEN
        RAISE EXCEPTION 'heartbeat retention belongs to the worker';
    END IF;
    RETURN OLD;
END;
$fence$;

DROP TRIGGER IF EXISTS fugue_heartbeat_retention_delete_fence_v1 ON public.fugue_audit_events;
CREATE TRIGGER fugue_heartbeat_retention_delete_fence_v1 BEFORE DELETE ON public.fugue_audit_events
FOR EACH ROW WHEN (OLD.tenant_id IS NULL AND OLD.target_id <> ''
   AND OLD.chain_id = 'platform-consumer-heartbeat:' || OLD.target_id AND OLD.chain_sequence > 0)
EXECUTE FUNCTION fugue_observation_maintenance.fence_heartbeat_retention_delete_v1();
ALTER TABLE public.fugue_audit_events ENABLE ALWAYS TRIGGER fugue_heartbeat_retention_delete_fence_v1;

REVOKE ALL ON FUNCTION fugue_observation_maintenance.next_heartbeat_retention_chain_v1(),
    fugue_observation_maintenance.heartbeat_retention_event_v1(public.fugue_audit_events),
    fugue_observation_maintenance.fence_heartbeat_retention_delete_v1(),
    fugue_observation_maintenance.read_heartbeat_retention_v1(integer),
    fugue_observation_maintenance.finish_heartbeat_retention_v1(text,text[],integer,integer,boolean) FROM PUBLIC;
REVOKE ALL ON fugue_observation_maintenance.heartbeat_retention_worker_progress FROM PUBLIC;
COMMIT;
