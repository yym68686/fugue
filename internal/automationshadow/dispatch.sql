-- Install after intents.sql. The worker can only append held rows derived
-- from a stored control-loop intent, and has no execution or claim grants.
CREATE OR REPLACE FUNCTION fugue_automation_shadow.dispatch_subject_v1(intent public.fugue_automation_action_intents)
RETURNS text
LANGUAGE sql IMMUTABLE
SET search_path = pg_catalog, pg_temp
AS $body$
    SELECT concat_ws(E'\n', intent.tenant_id, intent.scope_type, intent.scope_id,
        intent.rule_snapshot_json->'action'->>'type', intent.scope_id)
$body$;
REVOKE ALL ON FUNCTION fugue_automation_shadow.dispatch_subject_v1(public.fugue_automation_action_intents) FROM PUBLIC;

CREATE OR REPLACE FUNCTION fugue_automation_shadow.read_dispatch_input_v1(requested_intent text)
RETURNS TABLE (dispatch jsonb, next_token bigint)
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $body$
BEGIN
    IF NOT fugue_automation_shadow.worker_write_allowed_v1() THEN
        RAISE EXCEPTION 'automation shadow worker does not own the dispatch' USING ERRCODE = '55000';
    END IF;
    RETURN QUERY
    SELECT CASE WHEN d.id IS NULL THEN NULL ELSE
        (to_jsonb(d) - ARRAY['scope_type', 'scope_id', 'safety_decision_json'])
        || jsonb_build_object('scope', jsonb_build_object('type', d.scope_type, 'id', d.scope_id),
            'safety_decision', d.safety_decision_json) END,
        CASE WHEN d.id IS NULL AND COALESCE(f.last_token, 0) < 9223372036854775807 THEN COALESCE(f.last_token, 0) + 1 END
    FROM public.fugue_automation_action_intents AS i
    LEFT JOIN public.fugue_automation_action_dispatches AS d ON d.intent_id = i.id
    LEFT JOIN public.fugue_automation_action_fencing AS f ON f.subject_key = fugue_automation_shadow.dispatch_subject_v1(i)
    WHERE i.id = requested_intent AND i.source = 'control_loop' AND i.mode = 'shadow'
        AND i.status = 'observed' AND NOT i.production_mutation_allowed;
END
$body$;
REVOKE ALL ON FUNCTION fugue_automation_shadow.read_dispatch_input_v1(text) FROM PUBLIC;

CREATE OR REPLACE FUNCTION fugue_automation_shadow.append_held_dispatch_v1(candidate jsonb, observation_layer text)
RETURNS timestamptz
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $body$
DECLARE
    intent public.fugue_automation_action_intents%ROWTYPE;
    decision jsonb := candidate->'safety_decision';
    action_type text := candidate->>'action_type';
    contract_id text := candidate->>'contract_id';
    trigger_invariant text := candidate->>'trigger_invariant';
    mode text := decision->>'effective_mode';
    token bigint := (candidate->>'fencing_token')::bigint;
    expires timestamptz := (candidate->>'expires_at')::timestamptz;
    recorded timestamptz := clock_timestamp();
    dispatch_id text := candidate->>'id';
    wal_hash text := candidate->>'wal_hash';
BEGIN
    IF NOT fugue_automation_shadow.worker_write_allowed_v1() THEN
        RAISE EXCEPTION 'automation shadow worker does not own the dispatch' USING ERRCODE = '55000';
    END IF;
    IF jsonb_typeof(candidate) IS DISTINCT FROM 'object' OR octet_length(candidate::text) > 262144
       OR observation_layer IS NULL OR observation_layer NOT IN ('app','edge','none')
       OR candidate->>'status' IS DISTINCT FROM 'held' OR candidate->>'version' IS DISTINCT FROM '1'
       OR decision->'allowed' IS DISTINCT FROM 'false'::jsonb
       OR decision->'production_mutation_allowed' IS DISTINCT FROM 'false'::jsonb
       OR jsonb_typeof(decision->'pass') IS DISTINCT FROM 'boolean'
       OR jsonb_typeof(decision->'would_action') IS DISTINCT FROM 'boolean'
       OR mode IS NULL OR mode NOT IN ('disabled','shadow')
       OR (decision->'would_action' = 'true'::jsonb AND (mode <> 'shadow' OR decision->'pass' <> 'true'::jsonb))
       OR decision->>'generated_at' IS NULL
       OR (decision ? 'violations' AND jsonb_typeof(decision->'violations') <> 'array')
       OR wal_hash IS NULL OR wal_hash !~ '^sha256:[0-9a-f]{64}$'
       OR token IS NULL OR token <= 0 OR expires IS NULL THEN
        RAISE EXCEPTION 'invalid held automation dispatch' USING ERRCODE = '22023';
    END IF;

    SELECT i.* INTO intent FROM public.fugue_automation_action_intents AS i
    WHERE i.id = candidate->>'intent_id' AND i.source = 'control_loop' AND i.mode = 'shadow'
        AND i.status = 'observed' AND NOT i.production_mutation_allowed
    FOR UPDATE;
    IF NOT FOUND OR intent.tenant_id IS DISTINCT FROM candidate->>'tenant_id'
       OR intent.project_id IS DISTINCT FROM candidate->>'project_id'
       OR intent.policy_id IS DISTINCT FROM candidate->>'policy_id'
       OR intent.policy_generation::text IS DISTINCT FROM candidate->>'policy_generation'
       OR intent.rule_id IS DISTINCT FROM candidate->>'rule_id'
       OR intent.scope_type IS DISTINCT FROM candidate->'scope'->>'type'
       OR intent.scope_id IS DISTINCT FROM candidate->'scope'->>'id'
       OR intent.scope_id IS DISTINCT FROM candidate->>'subject'
       OR intent.scope_id IS DISTINCT FROM decision->>'subject'
       OR intent.idempotency_key IS DISTINCT FROM candidate->>'idempotency_key'
       OR intent.rollback_target IS DISTINCT FROM candidate->>'rollback_target'
       OR intent.evidence_json->>'app_revision' IS DISTINCT FROM candidate->>'source_generation'
       OR intent.rule_snapshot_json->'action'->>'type' IS DISTINCT FROM action_type
       OR intent.rule_snapshot_json->'safety'->>'action_contract_id' IS DISTINCT FROM contract_id
       OR intent.rule_snapshot_json->'trigger'->>'invariant_id' IS DISTINCT FROM trigger_invariant
       OR intent.rule_snapshot_json->'safety'->>'gate_policy_id' IS DISTINCT FROM decision->>'gate_policy_id'
       OR decision->>'contract_id' IS DISTINCT FROM contract_id
       OR expires > intent.expires_at
       OR (decision->>'expires_at' IS NOT NULL AND expires > (decision->>'expires_at')::timestamptz) THEN
        RAISE EXCEPTION 'held automation dispatch does not match its intent' USING ERRCODE = '22023';
    END IF;

    INSERT INTO public.fugue_automation_action_fencing (subject_key, tenant_id, last_token, updated_at)
        VALUES (fugue_automation_shadow.dispatch_subject_v1(intent), intent.tenant_id, 0, recorded)
    ON CONFLICT (subject_key) DO NOTHING;
    UPDATE public.fugue_automation_action_fencing AS f SET last_token = token, updated_at = recorded
    WHERE f.subject_key = fugue_automation_shadow.dispatch_subject_v1(intent)
        AND f.tenant_id = intent.tenant_id AND f.last_token = token - 1;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'automation dispatch fencing token changed' USING ERRCODE = '40001';
    END IF;

    INSERT INTO public.fugue_automation_action_dispatches (
        id, intent_id, tenant_id, project_id, policy_id, policy_generation, rule_id,
        scope_type, scope_id, action_type, contract_id, trigger_invariant, subject, source_generation,
        rollback_target, idempotency_key, wal_hash, safety_decision_json, status, fencing_token, version,
        expires_at, created_at, updated_at
    ) VALUES (
        dispatch_id, intent.id, intent.tenant_id, intent.project_id, intent.policy_id, intent.policy_generation, intent.rule_id,
        intent.scope_type, intent.scope_id, action_type, contract_id, trigger_invariant, intent.scope_id, intent.evidence_json->>'app_revision',
        intent.rollback_target, intent.idempotency_key, wal_hash, decision, 'held', token, 1,
        expires, recorded, recorded
    );

    INSERT INTO public.fugue_audit_events (
        id, tenant_id, actor_type, actor_id, action, target_type, target_id, metadata_json, created_at
    ) VALUES (
        'audit_shadow_dispatch_' || dispatch_id, intent.tenant_id, 'system', 'automation-shadow-control-loop',
        'automation.action_dispatch.prepare', 'automation_action_dispatch', dispatch_id,
        jsonb_build_object('intent_id', intent.id, 'app_id', intent.scope_id, 'action_type', action_type,
            'contract_id', contract_id, 'trigger_invariant', trigger_invariant, 'status', 'held',
            'effective_mode', mode, 'safety_pass', decision->>'pass', 'production_mutation_allowed', 'false',
            'fencing_token', token::text, 'wal_hash', wal_hash, 'observation_layer', observation_layer,
            'failure_reasons', jsonb_array_length(COALESCE(decision->'violations','[]'::jsonb))::text),
        recorded
    );
    RETURN recorded;
END
$body$;
REVOKE ALL ON FUNCTION fugue_automation_shadow.append_held_dispatch_v1(jsonb, text) FROM PUBLIC;
